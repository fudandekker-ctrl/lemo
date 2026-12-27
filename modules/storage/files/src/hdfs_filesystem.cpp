#include "lemo/storage/hdfs_files.hpp"
#include "lemo/common/detail/sha256.hpp"
#include "hdfs_read_backend.hpp"
#include "lemo/executor/executor.hpp"
#include <duckdb/common/file_system.hpp>
#include <algorithm>
#include <atomic>
#include <cstring>
#include <map>
#include <mutex>
#include <random>
#include <sstream>

namespace lemo {
namespace {
constexpr const char *prefix = "hdfs://lemo-scan-";
constexpr uint64_t range_bytes = 8 * 1024 * 1024;
struct Entry { std::string uri; hdfs_detail::Status status; bool direct_result = false; };
// Only the byte allowance is shared across cursors. Each session keeps its own
// immutable result tail, charged until the last in-flight read drops its reference.
struct ResultTail {
    ResultTail() = default;
    ResultTail(const ResultTail &) = delete;
    ResultTail &operator=(const ResultTail &) = delete;
    inline static std::atomic<uint64_t> retained{0};
    std::string uri;
    std::vector<char> data;

    static std::shared_ptr<const ResultTail> take(const std::string &uri, std::vector<char> &buffer) {
        auto result = std::make_shared<ResultTail>();
        result->uri = uri;
        const auto bytes = buffer.capacity();
        auto used = retained.load();
        do {
            if (bytes > range_bytes - used) return {};
        } while (!retained.compare_exchange_weak(used, used + bytes));
        result->data.swap(buffer);
        return result;
    }
    void read(HdfsReadBackend &reader, uint64_t file_size, uint64_t offset, char *out, uint64_t count) const {
        const uint64_t start = file_size - data.size();
        if (offset < start) {
            const auto missing = std::min(count, start - offset);
            reader.read_range(uri, offset, out, missing);
            offset += missing;
            out += missing;
            count -= missing;
        }
        // Only the legacy 8 MiB digest buffer can wrap. A prefetched
        // Parquet footer is contiguous and starts at an arbitrary offset.
        while (count) {
            const auto index = data.size() == range_bytes ? offset % range_bytes : offset - start;
            const auto size = std::min<uint64_t>(count, data.size() - index);
            std::memcpy(out, data.data() + index, size);
            offset += size;
            out += size;
            count -= size;
        }
    }
    ~ResultTail() {
        const auto bytes = data.capacity();
        std::vector<char>().swap(data);
        retained.fetch_sub(bytes);
    }
};
struct State {
    explicit State(std::unique_ptr<HdfsReadBackend> source) : reader(std::move(source)) {}
    std::unique_ptr<HdfsReadBackend> reader;
    std::atomic<bool> stopped{false};
    void check() const { if (stopped.load()) throw Cancelled(); }
    std::mutex result_mutex;
    std::shared_ptr<const ResultTail> result;
    void remember_footer(const Entry &entry, const char *out, uint64_t count) {
        // DuckDB prefetches at most 256 KiB at EOF. Keep only bytes already
        // fetched, never round a read up or fetch the whole result here.
        if (count > 256 * 1024) return;
        std::lock_guard<std::mutex> lock(result_mutex);
        check();
        if (result) return;
        try {
            std::vector<char> buffer(out, out + count);
            result = ResultTail::take(entry.uri, buffer);
        } catch (const std::bad_alloc &) {
            // Reuse is optional.
        }
    }
    void stop() {
        stopped = true;
        reader->request_stop();
        std::lock_guard<std::mutex> lock(result_mutex);
        result.reset();
    }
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
        : FileHandle(fs, path, flags), state(std::move(source)), entry(std::move(file)) {
        std::lock_guard<std::mutex> lock(state->result_mutex);
        if (state->result && state->result->uri == entry.uri) result = state->result;
    }
    std::weak_ptr<const ResultTail> result;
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
    std::string GetName() const override { return "lemo-hdfs-scan"; }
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
            const auto count = std::min<int64_t>(bytes, range_bytes);
            auto result = handle.result.lock();
            if (!result && handle.entry.direct_result) {
                std::lock_guard<std::mutex> lock(handle.state->result_mutex);
                if (handle.state->result && handle.state->result->uri == handle.entry.uri)
                    result = handle.state->result;
            }
            if (result)
                result->read(*handle.state->reader, handle.entry.status.bytes, offset, out, count);
            else
                handle.state->reader->read_range(handle.entry.uri, offset, out, count);
            verify(*handle.state, handle.entry);
            handle.check();
            if (handle.entry.direct_result && !result && offset + count == handle.entry.status.bytes)
                handle.state->remember_footer(handle.entry, out, count);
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
struct HdfsReadSession::Impl {
    std::shared_ptr<State> state;
    std::vector<std::shared_ptr<Routes>> registries;
    std::map<std::string, Entry> entries;
    std::mutex mutex;
    std::map<std::string, std::string> locations;
    std::string token;
    explicit Impl(std::unique_ptr<HdfsReadBackend> reader) : state(std::make_shared<State>(std::move(reader))) {
        std::random_device random; std::ostringstream name; name << prefix << std::hex;
        for (int i = 0; i < 4; ++i) name << random() << '-';
        token = name.str();

    }
    ~Impl() {
        state->stop();
        for (const auto &registry : registries) {
            std::lock_guard<std::mutex> lock(registry->mutex);
            for (const auto &location : locations) registry->entries.erase(location.second);
        }
    }
};
HdfsReadSession::HdfsReadSession() : impl_(std::make_unique<Impl>(configured_hdfs_backend())) {}
HdfsReadSession::HdfsReadSession(std::string endpoint, std::string authority, std::string user)
    : impl_(std::make_unique<Impl>(configured_hdfs_backend(std::move(endpoint), std::move(authority), std::move(user)))) {}
HdfsReadSession::~HdfsReadSession() = default;
void HdfsReadSession::request_stop() { impl_->state->stop(); }
HdfsReadStats HdfsReadSession::stats() const { return impl_->state->reader->stats(); }
void HdfsReadSession::configure(DuckDBExecutor &executor) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->state->check();
    auto &filesystem = executor.register_file_system("lemo-hdfs-scan", std::make_unique<HdfsFileSystem>());
    auto registry = static_cast<HdfsFileSystem &>(filesystem).registry;
    if (std::find(impl_->registries.begin(), impl_->registries.end(), registry) != impl_->registries.end()) return;
    std::lock_guard<std::mutex> route_lock(registry->mutex);
    impl_->registries.reserve(impl_->registries.size() + 1);
    try {
        for (const auto &entry : impl_->entries) registry->entries.emplace(entry.first, Route{impl_->state, entry.second});
    } catch (...) {
        for (const auto &entry : impl_->entries) registry->entries.erase(entry.first);
        throw;
    }
    impl_->registries.push_back(registry);
}
std::string HdfsReadSession::location(const std::string &uri, std::optional<uint64_t> expected_bytes) {
    return register_location(uri, expected_bytes, false);
}
std::string HdfsReadSession::direct_result_location(const std::string &uri, uint64_t expected_bytes) {
    return register_location(uri, expected_bytes, true);
}
std::string HdfsReadSession::register_location(const std::string &uri, std::optional<uint64_t> expected_bytes, bool direct) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->state->check();
    const auto found = impl_->locations.find(uri);
    if (found != impl_->locations.end()) {
        if (impl_->entries.at(found->second).direct_result != direct)
            throw std::runtime_error("HDFS file read mode changed");
        if (expected_bytes && impl_->entries.at(found->second).status.bytes != *expected_bytes)
            throw std::runtime_error("result length differs from receipt");
        return found->second;
    }
    validate_hdfs_uri(uri);
    Entry entry{uri, impl_->state->reader->stat(uri), direct};
    if (expected_bytes && entry.status.bytes != *expected_bytes) throw std::runtime_error("result length differs from receipt");
    impl_->state->check();
    if (impl_->locations.size() >= 10000) throw std::runtime_error("too many registered HDFS files");
    const auto path = impl_->token + "/" + std::to_string(impl_->locations.size()) + ".parquet";
    try {
        impl_->entries.emplace(path, entry);
        impl_->locations.emplace(uri, path);
        for (const auto &registry : impl_->registries) {
            std::lock_guard<std::mutex> route_lock(registry->mutex);
            registry->entries.emplace(path, Route{impl_->state, entry});
        }
    } catch (...) {
        impl_->locations.erase(uri); impl_->entries.erase(path);
        for (const auto &registry : impl_->registries) {
            std::lock_guard<std::mutex> route_lock(registry->mutex);
            registry->entries.erase(path);
        }
        throw;
    }
    return path;
}
std::string HdfsReadSession::read_metadata(const std::string &uri) {
    validate_hdfs_uri(uri); impl_->state->check();
    Entry entry{uri, impl_->state->reader->stat(uri)};
    if (!entry.status.bytes || entry.status.bytes > 8 * 1024 * 1024)
        throw std::runtime_error("metadata size outside 1..8 MiB");
    std::string data(entry.status.bytes, '\0');
    // The size lookup above already established the identity for this single range.
    impl_->state->check();
    impl_->state->reader->read_range(entry.uri, 0, data.data(), data.size());
    verify(*impl_->state, entry);
    return data;
}
FileFingerprint HdfsReadSession::fingerprint(const std::string &uri, uint64_t expected_bytes,
                                             const std::function<void()> &check, const std::string &reuse_if_sha256) {
    const auto path = location(uri, expected_bytes);
    Entry entry;
    { std::lock_guard<std::mutex> lock(impl_->mutex); entry = impl_->entries.at(path); }
    detail::Sha256 digest;
    std::vector<char> buffer(std::min(range_bytes, expected_bytes));
    // A boundary check covers the preceding range and the next one. The digest
    // stays private until the final check, including for an empty file.
    for (uint64_t offset = 0;;) {
        check();
        verify(*impl_->state, entry);
        if (offset == expected_bytes) break;
        const auto count = std::min<uint64_t>(buffer.size(), expected_bytes - offset);
        impl_->state->reader->read_range(entry.uri, offset, buffer.data(), count);
        digest.update(buffer.data(), count); offset += count;
    }
    FileFingerprint receipt{expected_bytes, detail::finish_hex(digest)};
    if (expected_bytes && receipt.sha256 == reuse_if_sha256) {
        std::lock_guard<std::mutex> lock(impl_->state->result_mutex);
        impl_->state->check();
        try {
            impl_->state->result = ResultTail::take(uri, buffer);
        } catch (const std::bad_alloc &) {
            // Reuse is optional. The verified source remains readable over HDFS.
        }
    }
    return receipt;
}
}
