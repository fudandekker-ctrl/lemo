#include "lemo/common/environment.hpp"
#include "lemo/storage/hdfs_native_backend.hpp"
#include "lemo/common/cancellation.hpp"
#include <cstdlib>

#ifdef LEMO_WITH_HDFSPP
#include <hdfspp/hdfspp.h>
#include <arpa/inet.h>
#include <chrono>
#include <condition_variable>
#include <future>
#include <map>
#include <mutex>
#include <thread>
#include <vector>
#endif

namespace lemo {
#ifdef LEMO_WITH_HDFSPP
namespace {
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
class NativeBackend final : public HdfsNativeBackend {
    struct File {
        std::unique_ptr<hdfs::FileHandle> handle;
        explicit File(hdfs::FileHandle *value) : handle(value) {}
    };
    std::string host_, port_, authority_, user_;
    // A FileSystem destructor stops its IoService, including a shared one.
    // Therefore both objects are private to this Task, never process-wide.
    std::shared_ptr<hdfs::IoService> service_;
    std::unique_ptr<hdfs::FileSystem> filesystem_;
    std::atomic<bool> stopped_{false};
    std::mutex dispatch_, connection_, files_mutex_;
    std::condition_variable range_available_;
    unsigned active_ranges_ = 0;
    // Each PositionRead opens a DataNode connection. Only diagnostic Workers
    // may try a wider window, still bounded per session across all files.
    static unsigned scan_limit(HdfsNativeScope scope) {
        if (scope != HdfsNativeScope::Scan) return 0;
        const auto value = lemo::get_environment("LEMO_WORKER_TRACE_HDFS_SCAN_RANGES");
        if (!value) return 1;
        const auto trace = lemo::get_environment("LEMO_QUERY_TRACE_ENABLED");
        if (!trace || std::string(trace) != "1")
            throw std::invalid_argument("HDFS scan range experiment requires Worker tracing");
        const std::string limit(value);
        if (limit == "1" || limit == "2" || limit == "4") return limit.front() - '0';
        throw std::invalid_argument("HDFS scan range experiment requires 1, 2 or 4");
    }
    const unsigned range_limit_;
    std::atomic<unsigned> range_peak_{0};
    std::atomic<uint64_t> range_wait_ns_{0}, range_waits_{0};
    class ScanRange {
        NativeBackend &owner_;
    public:
        explicit ScanRange(NativeBackend &owner) : owner_(owner) {
            if (owner_.scope_ != HdfsNativeScope::Scan) return;
            std::unique_lock<std::mutex> lock(owner_.dispatch_);
            if (!owner_.stopped_ && owner_.active_ranges_ == owner_.range_limit_) {
                Interval timing{owner_.range_wait_ns_};
                owner_.range_waits_.fetch_add(1, std::memory_order_relaxed);
                owner_.range_available_.wait(lock, [&] {
                    return owner_.stopped_ || owner_.active_ranges_ < owner_.range_limit_;
                });
            }
            owner_.check();
            ++owner_.active_ranges_;
            if (owner_.active_ranges_ > owner_.range_peak_.load(std::memory_order_relaxed))
                owner_.range_peak_.store(owner_.active_ranges_, std::memory_order_relaxed);
        }
        ScanRange(const ScanRange &) = delete;
        ScanRange &operator=(const ScanRange &) = delete;
        ~ScanRange() {
            if (owner_.scope_ != HdfsNativeScope::Scan) return;
            std::lock_guard<std::mutex> lock(owner_.dispatch_);
            --owner_.active_ranges_;
            owner_.range_available_.notify_one();
        }
    };
    bool connected_ = false;
    HdfsNativeScope scope_;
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
    void accept(const char *name, const hdfs::Status &status) const {
        check();
        if (scope_ == HdfsNativeScope::Warehouse && status.pathNotFound()) throw HdfsObjectNotFound();
        if (!status.ok()) throw std::runtime_error(std::string("native HDFS operation failed: ") +
                                                   name + " (status " + std::to_string(status.code()) + ')');
    }
    std::string path(const std::string &uri) const {
        validate_hdfs_uri(uri);
        const auto slash = uri.find('/', 7);
        if (uri.substr(7, slash - 7) != authority_) throw std::invalid_argument("native HDFS authority mismatch");
        return uri.substr(slash);
    }
    template<class Dispatch> void operation(const char *name, Dispatch dispatch) {
        auto result = std::make_shared<std::promise<hdfs::Status>>();
        auto future = result->get_future();
        {
            std::lock_guard<std::mutex> lock(dispatch_);
            check();
            dispatch([result](const hdfs::Status &status) { result->set_value(status); });
        }
        // Cancellation drains callbacks before the buffer/state can be released.
        accept(name, future.get());
    }
    void connect() {
        std::lock_guard<std::mutex> lock(connection_);
        check();
        if (connected_) return;
        {
            std::lock_guard<std::mutex> dispatch_lock(dispatch_);
            check();
            if (!filesystem_) {
                auto service = std::make_shared<JoinedIoService>();
                if (service->InitWorkers(2) != 2) throw std::runtime_error("native HDFS I/O worker startup failed");
                hdfs::Options options;
                if (scope_ == HdfsNativeScope::Warehouse) options.max_rpc_retries = hdfs::Options::kNoRetry;
                std::unique_ptr<hdfs::FileSystem> filesystem(hdfs::FileSystem::New(service, user_, options));
                if (!filesystem) throw std::runtime_error("native HDFS client creation failed");
                service_ = std::move(service);
                filesystem_ = std::move(filesystem);
            }
        }
        operation("connect", [&](auto complete) {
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
            operation("open", [&](auto complete) {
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
        if (scope_ == HdfsNativeScope::Warehouse) return file;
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
    NativeBackend(std::string endpoint, std::string authority, const std::string &user, HdfsNativeScope scope)
        : authority_(std::move(authority)), user_(user), range_limit_(scan_limit(scope)), scope_(scope) {
        const auto colon = endpoint.find(':');
        if (colon == std::string::npos || endpoint.find(':', colon+1) != std::string::npos)
            throw std::invalid_argument("native HDFS endpoint requires numeric IPv4:port");
        host_ = endpoint.substr(0, colon); port_ = endpoint.substr(colon+1);
        in_addr address{};
        if (inet_pton(AF_INET, host_.c_str(), &address) != 1 || port_.empty() || port_.find_first_not_of("0123456789") != std::string::npos || port_.size()>5 || std::stoul(port_)==0 || std::stoul(port_)>65535)
            throw std::invalid_argument("native HDFS endpoint requires numeric IPv4:port");
        validate_hdfs_uri("hdfs://"+authority_+"/probe");
    }
    ~NativeBackend() override {
        request_stop();
        if (service_) service_->Stop();
    }
    void request_stop() noexcept override {
        std::lock_guard<std::mutex> lock(dispatch_);
        if (stopped_.exchange(true)) return;
        range_available_.notify_all();
        if (filesystem_) filesystem_->CancelPendingConnect();
        std::lock_guard<std::mutex> files_lock(files_mutex_);
        for (auto &file : files_) file.second->handle->CancelOperations();
    }
    std::vector<std::string> directories(const std::string &uri) override {
        connect();
        std::vector<hdfs::StatInfo> entries;
        accept("list directory", filesystem_->GetListing(path(uri), &entries));
        std::vector<std::string> result;
        for (const auto &entry : entries)
            if (entry.file_type == hdfs::StatInfo::IS_DIR) result.push_back(entry.path);
        return result;
    }
    hdfs_detail::Status stat(const std::string &uri) override {
        return measured(false, [&] {
            connect();
            hdfs::StatInfo info;
            operation("get file info", [&](auto complete) {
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
            ScanRange range(*this);
            // Hadoop 3.4.2 permits concurrent PositionRead on one FileHandle.
            // operation() still fences dispatch against stop; each call owns
            // its buffer, completion and shared File until all callbacks finish.
            auto *data = static_cast<char *>(buffer); size_t total = 0;
            while (total < length) {
                size_t count = 0;
                Interval timing{range_read_ns_};
                operation("position read", [&](auto complete) {
                    file->handle->PositionRead(data+total, length-total, offset+total,
                        [&, complete](const hdfs::Status &status, size_t value) { count=value; complete(status); });
                });
                if (!count || count>length-total) throw std::runtime_error("native HDFS short read");
                total += count;
            }
            bytes_.fetch_add(total); return total;
        });
    }
    bool closed(const std::string &uri) override {
        connect();
        std::shared_ptr<hdfs::FileBlockLocation> blocks;
        operation("get block locations", [&](auto complete) {
            filesystem_->GetBlockLocations(path(uri), 0, 1,
                [&, complete](const hdfs::Status &status, std::shared_ptr<hdfs::FileBlockLocation> value) {
                    blocks = std::move(value);
                    complete(status);
                });
        });
        if (!blocks) throw std::runtime_error("missing native HDFS block locations");
        return !blocks->isUnderConstruction();
    }
    void remove(const std::string &uri) override {
        connect();
        try {
            operation("delete", [&](auto complete) { filesystem_->Delete(path(uri), false, complete); });
        } catch (const HdfsObjectNotFound &) {
            // The SDK maps a false DELETE response to path-not-found.
            // Confirm absence independently before accepting it.
            try { (void)stat(uri); }
            catch (const HdfsObjectNotFound &) { return; }
            throw std::runtime_error("native HDFS delete was not confirmed");
        }
    }
    HdfsReadStats stats() const noexcept override {
        return {status_count_.load(), range_count_.load(), failures_.load(), status_ns_.load(), range_ns_.load(), bytes_.load(),
            range_connect_ns_.load(), range_open_ns_.load(), 0, range_read_ns_.load(),
            range_wait_ns_.load(), range_waits_.load(), range_limit_, range_peak_.load()};
    }
};
}
#endif

bool hdfs_backend_uses_webhdfs() {
    const auto *value = lemo::get_environment("LEMO_STORAGE_HDFS_READ_BACKEND");
    const std::string backend = value ? value : "";
    if (backend == "webhdfs") return true;
    if (backend.empty() || backend == "libhdfspp") return false;
    throw std::invalid_argument("unknown HDFS read backend");
}

std::unique_ptr<HdfsNativeBackend> native_hdfs_backend(
    std::string endpoint, std::string authority, const std::string &user, HdfsNativeScope scope) {
#ifdef LEMO_WITH_HDFSPP
    return std::make_unique<NativeBackend>(std::move(endpoint), std::move(authority), user, scope);
#else
    (void)endpoint;
    (void)authority;
    (void)user;
    (void)scope;
    throw std::runtime_error("libhdfspp backend was not built");
#endif
}
}
