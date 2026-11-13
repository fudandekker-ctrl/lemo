#include "hdfs_read_backend.hpp"
#include "cspark/executor/executor.hpp"
#include <cstdlib>
#include <cstring>
#ifdef CSPARK_WITH_HDFSPP
#include <hdfspp/hdfspp.h>
#include <arpa/inet.h>
#include <future>
#include <map>
#include <mutex>
#include <chrono>
#include <thread>
#include <vector>
#endif
namespace cspark {
namespace {
std::string setting(const char *name) { auto value = std::getenv(name); return value ? value : ""; }
class WebBackend final : public HdfsReadBackend {
public:
    explicit WebBackend(WebHdfsReader reader) : reader_(std::move(reader)) {}
    hdfs_detail::Status stat(const std::string &uri) override { return hdfs_detail::stat(reader_, uri); }
    void read_range(const std::string &uri, uint64_t offset, void *buffer, uint64_t length) override {
        if (!buffer && length) throw std::invalid_argument("missing HDFS read buffer");
        const auto data = reader_.read_range(uri, offset, length);
        if (!data.empty()) std::memcpy(buffer, data.data(), data.size());
    }
    void request_stop() noexcept override { reader_.request_stop(); }
    HdfsReadStats stats() const noexcept override { return reader_.stats(); }
private:
    WebHdfsReader reader_;
};
#ifdef CSPARK_WITH_HDFSPP
// SDK Stop() only signals the context. Join before FileSystem destroys its
// NameNode/RpcEngine members, which can still be referenced by running callbacks.
class JoinedIoService final : public hdfs::IoService {
    std::shared_ptr<hdfs::IoService> service_ = hdfs::IoService::MakeShared();
    std::vector<std::thread> workers_;
public:
    ~JoinedIoService() override { Stop(); }
    unsigned int InitDefaultWorkers() override { return InitWorkers(2); }
    unsigned int InitWorkers(unsigned int count) override {
        for (unsigned int i = 0; i < count; ++i) AddWorkerThread();
        return count;
    }
    bool AddWorkerThread() override {
        workers_.emplace_back([service = service_] { service->Run(); });
        return true;
    }
    unsigned int GetWorkerThreadCount() override { return workers_.size(); }
    void PostTask(std::function<void(void)> task) override { service_->PostTask(std::move(task)); }
    void Run() override { service_->Run(); }
    void Stop() override {
        service_->Stop();
        for (auto &worker : workers_) if (worker.joinable()) worker.join();
    }
    boost::asio::io_service &GetRaw() override { return service_->GetRaw(); }
};
class NativeBackend final : public HdfsReadBackend {
    struct File {
        std::unique_ptr<hdfs::FileHandle> handle;
        explicit File(hdfs::FileHandle *value) : handle(value) {}
    };
    std::string host_, port_, authority_;
    // A FileSystem destructor stops its IoService, including a shared one.
    // Therefore both objects are private to this Task, never process-wide.
    std::shared_ptr<hdfs::IoService> service_;
    std::unique_ptr<hdfs::FileSystem> filesystem_;
    std::atomic<bool> stopped_{false};
    std::mutex dispatch_, connection_, files_mutex_;
    bool connected_ = false;
    std::map<std::string, std::shared_ptr<File>> files_;
    std::atomic<uint64_t> status_count_{0}, range_count_{0}, failures_{0}, status_ns_{0}, range_ns_{0}, bytes_{0};
    std::atomic<uint64_t> range_connect_ns_{0}, range_open_ns_{0}, range_read_ns_{0};
    struct Interval {
        std::atomic<uint64_t> &counter;
        std::chrono::steady_clock::time_point begin = std::chrono::steady_clock::now();
        ~Interval() {
            counter.fetch_add(std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now()-begin).count(), std::memory_order_relaxed);
        }
    };
    void check() const { if (stopped_) throw Cancelled(); }
    void accept(const hdfs::Status &status) const {
        check();
        if (!status.ok()) throw std::runtime_error("native HDFS operation failed (details redacted)");
    }
    std::string path(const std::string &uri) const {
        validate_hdfs_uri(uri);
        const auto slash = uri.find('/', 7);
        if (uri.substr(7, slash - 7) != authority_) throw std::invalid_argument("native HDFS authority mismatch");
        return uri.substr(slash);
    }
    template<class Dispatch> void operation(Dispatch dispatch) {
        auto result = std::make_shared<std::promise<hdfs::Status>>();
        auto future = result->get_future();
        {
            std::lock_guard<std::mutex> lock(dispatch_);
            check();
            dispatch([result](const hdfs::Status &status) { result->set_value(status); });
        }
        // Cancellation drains callbacks before the buffer/state can be released.
        accept(future.get());
    }
    void connect() {
        std::lock_guard<std::mutex> lock(connection_);
        check();
        if (connected_) return;
        operation([&](auto complete) {
            filesystem_->Connect(host_, port_, [complete](const hdfs::Status &status, hdfs::FileSystem *) { complete(status); });
        });
        connected_ = true;
    }
    std::shared_ptr<File> open(const std::string &uri) {
        {
            std::lock_guard<std::mutex> lock(files_mutex_);
            auto found = files_.find(uri);
            if (found != files_.end()) return found->second;
        }
        hdfs::FileHandle *raw = nullptr;
        try {
            operation([&](auto complete) {
                filesystem_->Open(path(uri), [&, complete](const hdfs::Status &status, hdfs::FileHandle *handle) {
                    raw = handle; complete(status);
                });
            });
        } catch (...) { delete raw; throw; }
        if (!raw) throw std::runtime_error("native HDFS open returned no handle");
        auto file = std::make_shared<File>(raw);
        std::lock_guard<std::mutex> dispatch_lock(dispatch_);
        check();
        std::lock_guard<std::mutex> lock(files_mutex_);
        return files_.emplace(uri, file).first->second;
    }
    template<class Function> auto measured(bool range, Function function) -> decltype(function()) {
        const auto start = std::chrono::steady_clock::now();
        (range ? range_count_ : status_count_).fetch_add(1);
        const auto finish = [&] {
            const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-start).count();
            (range ? range_ns_ : status_ns_).fetch_add(ns);
        };
        try { auto value = function(); finish(); return value; }
        catch (...) { failures_.fetch_add(1); finish(); throw; }
    }
public:
    NativeBackend(std::string endpoint, std::string authority, const std::string &user) : authority_(std::move(authority)) {
        const auto colon = endpoint.find(':');
        if (colon == std::string::npos || endpoint.find(':', colon+1) != std::string::npos)
            throw std::invalid_argument("native HDFS endpoint requires numeric IPv4:port");
        host_ = endpoint.substr(0, colon); port_ = endpoint.substr(colon+1);
        in_addr address{};
        if (inet_pton(AF_INET, host_.c_str(), &address) != 1 || port_.empty() || port_.find_first_not_of("0123456789") != std::string::npos || port_.size()>5 || std::stoul(port_)==0 || std::stoul(port_)>65535)
            throw std::invalid_argument("native HDFS endpoint requires numeric IPv4:port");
        validate_hdfs_uri("hdfs://"+authority_+"/probe");
        service_ = std::make_shared<JoinedIoService>();
        if (service_->InitWorkers(2) != 2) throw std::runtime_error("native HDFS I/O worker startup failed");
        filesystem_.reset(hdfs::FileSystem::New(service_, user, hdfs::Options{}));
        if (!filesystem_) throw std::runtime_error("native HDFS client creation failed");
    }
    ~NativeBackend() override { request_stop(); service_->Stop(); }
    void request_stop() noexcept override {
        std::lock_guard<std::mutex> lock(dispatch_);
        if (stopped_.exchange(true)) return;
        filesystem_->CancelPendingConnect();
        std::lock_guard<std::mutex> files_lock(files_mutex_);
        for (auto &file : files_) file.second->handle->CancelOperations();
    }
    hdfs_detail::Status stat(const std::string &uri) override {
        return measured(false, [&] {
            connect();
            hdfs::StatInfo info;
            operation([&](auto complete) {
                filesystem_->GetFileInfo(path(uri), [&, complete](const hdfs::Status &status, const hdfs::StatInfo &value) {
                    info = value; complete(status);
                });
            });
            if (info.file_type != hdfs::StatInfo::IS_FILE || info.length>INT64_MAX || info.modification_time>INT64_MAX)
                throw std::runtime_error("invalid native HDFS file status");
            return hdfs_detail::Status{info.length, info.modification_time, std::to_string(info.fileid)};
        });
    }
    void read_range(const std::string &uri, uint64_t offset, void *buffer, uint64_t length) override {
        measured(true, [&] {
            if (!buffer || !length || length>8*1024*1024 || offset>INT64_MAX || length>INT64_MAX-offset)
                throw std::invalid_argument("invalid native HDFS range");
            { Interval timing{range_connect_ns_}; connect(); }
            auto file = [&] { Interval timing{range_open_ns_}; return open(uri); }();
            // Hadoop 3.4.2 permits concurrent PositionRead on one FileHandle.
            // operation() still fences dispatch against stop; each call owns
            // its buffer, completion and shared File until all callbacks finish.
            auto *data = static_cast<char *>(buffer); size_t total = 0;
            while (total < length) {
                size_t count = 0;
                Interval timing{range_read_ns_};
                operation([&](auto complete) {
                    file->handle->PositionRead(data+total, length-total, offset+total,
                        [&, complete](const hdfs::Status &status, size_t value) { count=value; complete(status); });
                });
                if (!count || count>length-total) throw std::runtime_error("native HDFS short read");
                total += count;
            }
            bytes_.fetch_add(total); return total;
        });
    }
    HdfsReadStats stats() const noexcept override {
        return {status_count_.load(), range_count_.load(), failures_.load(), status_ns_.load(), range_ns_.load(), bytes_.load(),
            range_connect_ns_.load(), range_open_ns_.load(), 0, range_read_ns_.load()};
    }
};
#endif
}
std::unique_ptr<HdfsReadBackend> web_hdfs_backend(WebHdfsReader reader) { return std::make_unique<WebBackend>(std::move(reader)); }
std::unique_ptr<HdfsReadBackend> configured_hdfs_backend() {
    return configured_hdfs_backend(setting("CSPARK_HDFS_ENDPOINT"), setting("CSPARK_HDFS_AUTHORITY"), setting("CSPARK_HDFS_USER"));
}
std::unique_ptr<HdfsReadBackend> configured_hdfs_backend(std::string endpoint, std::string authority, std::string user) {
    auto backend = setting("CSPARK_HDFS_READ_BACKEND");
    if (backend == "webhdfs") return web_hdfs_backend(WebHdfsReader(
        std::move(endpoint), authority, user));
    if (!backend.empty() && backend != "libhdfspp") throw std::invalid_argument("unknown HDFS read backend");
#ifdef CSPARK_WITH_HDFSPP
    return std::make_unique<NativeBackend>(setting("CSPARK_HDFS_RPC_ENDPOINT"), authority, user);
#else
    throw std::runtime_error("libhdfspp backend was not built");
#endif
}
}
