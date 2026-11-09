#include "hdfs_filesystem.hpp"
#include "hdfs_read_backend.hpp"
#include "cspark/executor/executor.hpp"
#include <duckdb/common/file_system.hpp>
#include <algorithm>
#include <atomic>
#include <cstring>
#include <map>
#include <mutex>
#include <random>
#include <sstream>

namespace cspark {
namespace {
constexpr const char *prefix = "hdfs://cspark-scan-";
struct Entry { std::string uri; hdfs_detail::Status status; };
struct State {
    explicit State(std::unique_ptr<HdfsReadBackend> source) : reader(std::move(source)) {}
    std::unique_ptr<HdfsReadBackend> reader;
    std::atomic<bool> stopped{false};
    void check() const { if (stopped.load()) throw Cancelled(); }
    void stop() { stopped = true; reader->request_stop(); }
};
struct Route { std::weak_ptr<State> state; Entry entry; };
// Routes are process-local capabilities, not file metadata or shared data cache.
// Erased by the owning session; each open handle independently retains State.
struct Routes { std::mutex mutex; std::map<std::string, Route> entries; };
std::pair<std::shared_ptr<State>, Entry> resolve(Routes &routes, const std::string &path) {
    std::lock_guard<std::mutex> lock(routes.mutex);
    const auto found = routes.entries.find(path);
    if (found == routes.entries.end()) throw std::runtime_error("unknown HDFS scan capability");
    auto state = found->second.state.lock();
    if (!state) throw Cancelled();
    state->check();
    return {std::move(state), found->second.entry};
}
void verify(State &state, const Entry &entry) {
    state.check();
    if (!(state.reader->stat(entry.uri) == entry.status))
        throw std::runtime_error("registered HDFS file changed");
    state.check();
}
struct Handle : duckdb::FileHandle {
    Handle(duckdb::FileSystem &fs, const std::string &path, duckdb::FileOpenFlags flags,
        std::shared_ptr<State> source, Entry file)
        : FileHandle(fs, path, flags), state(std::move(source)), entry(std::move(file)) {}
    std::shared_ptr<State> state;
    Entry entry;
    std::atomic<bool> closed{false};
    std::mutex cursor_mutex;
    uint64_t cursor = 0;
    void check() const { state->check(); if (closed.load()) throw std::runtime_error("closed HDFS scan handle"); }
    void Close() override { closed = true; }
};
class HdfsFileSystem final : public duckdb::FileSystem {
public:
    std::shared_ptr<Routes> registry = std::make_shared<Routes>();
    std::string GetName() const override { return "cspark-hdfs-scan"; }
    bool CanHandleFile(const duckdb::string &path) override { return path.rfind(prefix, 0) == 0; }
    bool CanSeek() override { return true; }
    bool OnDiskFile(duckdb::FileHandle &) override { return false; }
    duckdb::unique_ptr<duckdb::FileHandle> OpenFile(const duckdb::string &path,
        duckdb::FileOpenFlags flags, duckdb::optional_ptr<duckdb::FileOpener>) override {
        if (!flags.OpenForReading() || flags.OpenForWriting())
            throw std::runtime_error("HDFS scan filesystem is read-only");
        auto route = resolve(*registry, path);
        verify(*route.first, route.second);
        return duckdb::make_uniq<Handle>(*this, path, flags, std::move(route.first), std::move(route.second));
    }
    int64_t GetFileSize(duckdb::FileHandle &file) override {
        auto &handle = static_cast<Handle &>(file); handle.check(); return handle.entry.status.bytes;
    }
    duckdb::FileType GetFileType(duckdb::FileHandle &) override { return duckdb::FileType::FILE_TYPE_REGULAR; }
    duckdb::timestamp_t GetLastModifiedTime(duckdb::FileHandle &file) override {
        auto &handle = static_cast<Handle &>(file); handle.check();
        const auto modified = handle.entry.status.modified;
        if (modified > static_cast<uint64_t>(INT64_MAX) / 1000) throw std::runtime_error("HDFS mtime overflow");
        return duckdb::timestamp_t(static_cast<int64_t>(modified * 1000));
    }
    void Read(duckdb::FileHandle &file, void *buffer, int64_t bytes, duckdb::idx_t offset) override {
        auto &handle = static_cast<Handle &>(file); handle.check();
        if (bytes < 0 || offset > handle.entry.status.bytes ||
            static_cast<uint64_t>(bytes) > handle.entry.status.bytes - offset)
            throw std::runtime_error("HDFS scan read beyond EOF");
        if (!bytes) return;
        verify(*handle.state, handle.entry);
        auto *out = static_cast<char *>(buffer);
        while (bytes) {
            handle.check();
            const auto count = std::min<int64_t>(bytes, 8 * 1024 * 1024);
            const auto data = handle.state->reader->read_range(handle.entry.uri, offset, count);
            verify(*handle.state, handle.entry);
            handle.check();
            std::memcpy(out, data.data(), data.size());
            out += count; offset += count; bytes -= count;
        }
    }
    int64_t Read(duckdb::FileHandle &file, void *buffer, int64_t bytes) override {
        auto &handle = static_cast<Handle &>(file);
        std::lock_guard<std::mutex> lock(handle.cursor_mutex);
        handle.check();
        if (bytes < 0) throw std::runtime_error("negative HDFS scan read");
        const auto count = std::min<uint64_t>(bytes, handle.entry.status.bytes - handle.cursor);
        Read(file, buffer, count, handle.cursor); handle.cursor += count; return count;
    }
    void Seek(duckdb::FileHandle &file, duckdb::idx_t offset) override {
        auto &handle = static_cast<Handle &>(file);
        std::lock_guard<std::mutex> lock(handle.cursor_mutex); handle.check();
        if (offset > handle.entry.status.bytes) throw std::runtime_error("HDFS scan seek beyond EOF");
        handle.cursor = offset;
    }
    duckdb::idx_t SeekPosition(duckdb::FileHandle &file) override {
        auto &handle = static_cast<Handle &>(file);
        std::lock_guard<std::mutex> lock(handle.cursor_mutex); handle.check(); return handle.cursor;
    }
    duckdb::vector<duckdb::OpenFileInfo> Glob(const duckdb::string &path, duckdb::FileOpener *) override {
        resolve(*registry, path); return {duckdb::OpenFileInfo(path)};
    }
    bool FileExists(const duckdb::string &path, duckdb::optional_ptr<duckdb::FileOpener>) override {
        resolve(*registry, path); return true;
    }
};
}
struct HdfsScanFiles::Impl {
    std::shared_ptr<State> state;
    std::shared_ptr<Routes> registry;
    std::mutex mutex;
    std::map<std::string, std::string> locations;
    std::string token;
    Impl(DuckDBExecutor &executor, std::unique_ptr<HdfsReadBackend> reader) : state(std::make_shared<State>(std::move(reader))) {
        std::random_device random; std::ostringstream name; name << prefix << std::hex;
        for (int i = 0; i < 4; ++i) name << random() << '-';
        token = name.str();
        auto &filesystem = executor.register_file_system("cspark-hdfs-scan", std::make_unique<HdfsFileSystem>());
        registry = static_cast<HdfsFileSystem &>(filesystem).registry;
    }
    ~Impl() {
        state->stop();
        std::lock_guard<std::mutex> lock(registry->mutex);
        for (const auto &location : locations) registry->entries.erase(location.second);
    }
};
HdfsScanFiles::HdfsScanFiles(DuckDBExecutor &executor, WebHdfsReader reader)
    : HdfsScanFiles(executor, web_hdfs_backend(std::move(reader))) {}
HdfsScanFiles::HdfsScanFiles(DuckDBExecutor &executor, std::unique_ptr<HdfsReadBackend> reader)
    : impl_(std::make_unique<Impl>(executor, std::move(reader))) {}
HdfsScanFiles::~HdfsScanFiles() = default;
void HdfsScanFiles::request_stop() { impl_->state->stop(); }
HdfsReadStats HdfsScanFiles::stats() const { return impl_->state->reader->stats(); }
std::string HdfsScanFiles::location(const std::string &uri) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->state->check();
    const auto found = impl_->locations.find(uri);
    if (found != impl_->locations.end()) return found->second;
    validate_hdfs_uri(uri);
    Entry entry{uri, impl_->state->reader->stat(uri)};
    impl_->state->check();
    const auto path = impl_->token + "/" + std::to_string(impl_->locations.size()) + ".parquet";
    std::lock_guard<std::mutex> route_lock(impl_->registry->mutex);
    const auto added = impl_->registry->entries.emplace(path, Route{impl_->state, std::move(entry)});
    if (!added.second) throw std::runtime_error("duplicate HDFS scan capability");
    try { impl_->locations.emplace(uri, path); }
    catch (...) { impl_->registry->entries.erase(added.first); throw; }
    return path;
}
}
