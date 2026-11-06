#pragma once
#include "cspark/storage/immutable_file.hpp"
#include "cspark/common/query_trace.h"
#include "cspark/common/block_sink.hpp"
#include <duckdb/common/file_system.hpp>
#include <atomic>
#include <map>
#include <optional>
#include <mutex>
#include <condition_variable>
#include <chrono>

namespace cspark::executor_detail {
struct OutputWriteTrace {
    bool enabled = cspark_query_trace_enabled();
    std::atomic<uint64_t> write_ns{0}, write_calls{0}, write_bytes{0}, ordered_wait_ns{0},
        fingerprint_ns{0}, close_ns{0}, sync_ns{0}, sync_calls{0}, store_append_ns{0}, store_seal_ns{0};
    uint64_t now() const {
        return enabled ? static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count()) : 0;
    }
    void add(std::atomic<uint64_t> &counter,uint64_t begin) const {
        if(enabled)counter.fetch_add(now()-begin,std::memory_order_relaxed);
    }
};
struct OutputFingerprintRegistry {
    struct Container {
        std::filesystem::path path;
        uint64_t bytes=0,segment_count=0;
        bool opened=false;
        std::mutex mutex;
    };
    struct State {
        std::shared_ptr<OutputWriteTrace> trace;
        std::shared_ptr<BlockSinkFactory> output_store;
        std::unique_ptr<BlockSink> sink;
        std::shared_ptr<const ManagedBuffer> payload;
        FingerprintStream stream;
        uint64_t bytes = 0, offset = 0;
        std::vector<FileSegment> segments;
        std::shared_ptr<Container> container;
        bool opened = false, aborted = false;
        std::optional<FileFingerprint> receipt;
        std::mutex mutex;
        std::condition_variable changed;
        std::function<void()> check_cancelled;
    };
    std::mutex mutex;
    std::map<std::string,std::shared_ptr<State>> states;
};
// Registered once for the database lifetime. Never extract/unregister a
// filesystem while other connections may hold DuckDB registry snapshots.
class OutputFingerprintFileSystem final : public duckdb::FileSystem {
public:
    using State = OutputFingerprintRegistry::State;
    struct Handle final : duckdb::FileHandle {
        duckdb::unique_ptr<duckdb::FileHandle> inner;
        std::shared_ptr<State> state;
        Handle(OutputFingerprintFileSystem &fs, const std::string &path, duckdb::FileOpenFlags flags,
               duckdb::unique_ptr<duckdb::FileHandle> file, std::shared_ptr<State> value)
            : FileHandle(fs,path,flags), inner(std::move(file)), state(std::move(value)) {}
        void Close() override {
            if (!inner && !state->sink) return;
            try {
                const auto closed_begin=state->trace->now();
                if(inner){inner->Close(); inner.reset();}
                state->trace->add(state->trace->close_ns,closed_begin);
                std::lock_guard<std::mutex> lock(state->mutex);
                if (!state->aborted) {
                    if(state->sink){
                        const auto seal_begin=state->trace->now();
                        state->payload=state->sink->seal();state->sink.reset();
                        state->trace->add(state->trace->store_seal_ns,seal_begin);
                    }
                    const auto hash_begin=state->trace->now();
                    state->receipt = state->stream.finish();
                    state->trace->add(state->trace->fingerprint_ns,hash_begin);
                }
            } catch (...) {
                { std::lock_guard<std::mutex> lock(state->mutex); state->aborted = true; }
                state->changed.notify_all(); throw;
            }
        }
        ~Handle() override {
            if (inner || state->sink) {
                { std::lock_guard<std::mutex> lock(state->mutex); state->aborted = true; }
                state->changed.notify_all();
                try { if(inner)inner->AbortWrite();state->sink.reset(); } catch (...) {}
            }
        }
    };
    explicit OutputFingerprintFileSystem(std::shared_ptr<OutputFingerprintRegistry> registry)
        : local_(CreateLocal()), registry_(std::move(registry)) {}
    std::string GetName() const override { return "cspark_output_fingerprint"; }
    bool CanHandleFile(const std::string &path) override {
        std::lock_guard<std::mutex> lock(registry_->mutex);
        return registry_->states.count(path) != 0;
    }
    bool IsLocalFileSystem() const override { return true; }
    duckdb::unique_ptr<duckdb::FileHandle> OpenFile(const std::string &path, duckdb::FileOpenFlags flags,
        duckdb::optional_ptr<duckdb::FileOpener> opener = nullptr) override {
        std::shared_ptr<State> state;
        {
            std::lock_guard<std::mutex> lock(registry_->mutex);
            const auto found = registry_->states.find(path);
            if (found != registry_->states.end()) state = found->second;
        }
        // A path can retire after filesystem routing but before OpenFile.
        if (!state) return local_->OpenFile(path,flags,opener);
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            if (state->opened) throw std::runtime_error("output fingerprint file reopened");
            state->opened = true;
        }
        if(state->output_store) {
            state->sink=state->output_store->create(path);
            if(!state->sink)throw std::runtime_error("Shuffle output store returned no sink");
            return duckdb::make_uniq<Handle>(*this,path,flags,nullptr,state);
        }
        if(state->container) {
            auto &container=*state->container;std::lock_guard<std::mutex> lock(container.mutex);
            if(!container.opened && local_->FileExists(container.path.string(),opener))
                throw std::runtime_error("Shuffle container is active or already exists");
            auto file=local_->OpenFile(container.path.string(),
                duckdb::FileFlags::FILE_FLAGS_WRITE | duckdb::FileFlags::FILE_FLAGS_FILE_CREATE,opener);
            container.opened=true;
            return duckdb::make_uniq<Handle>(*this,path,flags,std::move(file),state);
        }
        return duckdb::make_uniq<Handle>(*this,path,flags,local_->OpenFile(path,flags,opener),state);
    }
    int64_t Write(duckdb::FileHandle &, void *, int64_t) override {
        throw std::runtime_error("output fingerprint requires positioned writes");
    }
    void Write(duckdb::FileHandle &file, void *data, int64_t bytes, duckdb::idx_t offset) override {
        auto &handle = file.Cast<Handle>();auto &state=*handle.state;
        if (bytes==0) return;
        if (bytes<0) throw std::runtime_error("invalid output fingerprint write length");
        try {
            {
                const auto wait_begin=state.trace->now();
                std::unique_lock<std::mutex> lock(state.mutex);
                // DuckDB's CONCURRENT_SEQUENTIAL queue materializes contiguous
                // requests. Admit/hash them in logical order, then let their
                // actual positioned IO overlap. Never buffer payloads here.
                while (offset>state.bytes && !state.aborted) {
                    state.check_cancelled();
                    state.changed.wait_for(lock,std::chrono::milliseconds(10));
                }
                state.check_cancelled();
                if (state.aborted || offset!=state.bytes)
                    throw std::runtime_error("invalid output fingerprint write offset");
                state.trace->add(state.trace->ordered_wait_ns,wait_begin);
                uint64_t physical=0;
                if(state.container) {
                    auto &container=*state.container;std::lock_guard<std::mutex> guard(container.mutex);
                    physical=container.bytes;
                    if(uint64_t(bytes)>uint64_t(INT64_MAX)-container.bytes)throw std::runtime_error("Shuffle container size overflow");
                    // Reserve disjoint physical ranges under the container lock;
                    // the per-stream lock still orders native logical writes.
                    if(!state.segments.empty() && state.segments.back().offset+state.segments.back().bytes==container.bytes)
                        state.segments.back().bytes+=static_cast<uint64_t>(bytes);
                    else {
                        if(container.segment_count>=1000000)throw std::runtime_error("Shuffle segment count exceeds limit");
                        ++container.segment_count;state.segments.push_back({state.bytes,container.bytes,static_cast<uint64_t>(bytes)});
                    }
                    container.bytes+=static_cast<uint64_t>(bytes);
                }
                if(state.sink) {
                    const auto store_begin=state.trace->now();
                    state.sink->append(data,static_cast<uint64_t>(bytes));
                    state.trace->add(state.trace->store_append_ns,store_begin);
                }
                else if(state.container) {
                    const auto io_begin=state.trace->now();
                    local_->Write(*handle.inner,data,bytes,physical);
                    state.trace->add(state.trace->write_ns,io_begin);
                }
                const auto hash_begin=state.trace->now();
                state.stream.append(data,static_cast<size_t>(bytes));
                state.trace->add(state.trace->fingerprint_ns,hash_begin);
                state.bytes+=static_cast<uint64_t>(bytes);
            }
            state.changed.notify_all();
            if(state.offset>uint64_t(INT64_MAX) || offset>uint64_t(INT64_MAX)-state.offset || uint64_t(bytes)>uint64_t(INT64_MAX)-state.offset-offset)throw std::runtime_error("Shuffle segment size overflow");
            if(!state.output_store && !state.container) {
                const auto io_begin=state.trace->now();
                local_->Write(*handle.inner,data,bytes,state.offset+offset);
                state.trace->add(state.trace->write_ns,io_begin);
            }
            if(state.trace->enabled) {
                state.trace->write_calls.fetch_add(1,std::memory_order_relaxed);
                state.trace->write_bytes.fetch_add(static_cast<uint64_t>(bytes),std::memory_order_relaxed);
            }
        } catch (...) {
            { std::lock_guard<std::mutex> lock(state.mutex); state.aborted=true; }
            state.changed.notify_all();throw;
        }
    }
    duckdb::FileWriteMode GetWriteMode(duckdb::FileHandle &) override { return duckdb::FileWriteMode::CONCURRENT_SEQUENTIAL; }
    int64_t GetFileSize(duckdb::FileHandle &file) override {
        auto &handle=file.Cast<Handle>();
        if(!handle.state->container && !handle.state->output_store)return handle.inner->GetFileSize();
        std::lock_guard<std::mutex> lock(handle.state->mutex);return handle.state->bytes;
    }
    duckdb::timestamp_t GetLastModifiedTime(duckdb::FileHandle &file) override {
        auto &handle=file.Cast<Handle>();
        return handle.inner?local_->GetLastModifiedTime(*handle.inner):duckdb::timestamp_t(0);
    }
    duckdb::FileType GetFileType(duckdb::FileHandle &file) override {
        auto &handle=file.Cast<Handle>();
        return handle.inner?local_->GetFileType(*handle.inner):duckdb::FileType::FILE_TYPE_REGULAR;
    }
    duckdb::FileMetadata Stats(duckdb::FileHandle &file) override {
        auto &handle=file.Cast<Handle>();
        if(handle.state->output_store) {
            std::lock_guard<std::mutex> lock(handle.state->mutex);
            duckdb::FileMetadata value;value.file_size=static_cast<int64_t>(handle.state->bytes);
            value.file_type=duckdb::FileType::FILE_TYPE_REGULAR;value.last_modification_time=duckdb::timestamp_t(0);return value;
        }
        auto result=local_->Stats(*handle.inner);
        if(handle.state->container) {std::lock_guard<std::mutex> lock(handle.state->mutex);result.file_size=handle.state->bytes;}
        return result;
    }
    duckdb::optional<duckdb::FileMetadata> GetStatsIfExists(const duckdb::OpenFileInfo &file,
        duckdb::optional_ptr<duckdb::FileOpener> opener = nullptr) override {
        {std::lock_guard<std::mutex> lock(registry_->mutex);
            const auto found=registry_->states.find(file.path);
            if(found!=registry_->states.end() && found->second->output_store) {
                auto &state=*found->second;std::lock_guard<std::mutex> guard(state.mutex);
                if(!state.opened)return duckdb::nullopt;
                duckdb::FileMetadata value;value.file_size=static_cast<int64_t>(state.bytes);
                value.file_type=duckdb::FileType::FILE_TYPE_REGULAR;value.last_modification_time=duckdb::timestamp_t(0);return value;
            }
            if(found!=registry_->states.end() && found->second->container) {
                auto &state=*found->second;
                std::lock_guard<std::mutex> guard(state.mutex);
                if(!state.opened)return duckdb::nullopt;
                auto result=local_->GetStatsIfExists(duckdb::OpenFileInfo(state.container->path.string()),opener);
                if(result)result->file_size=state.bytes;
                return result;
            }}
        return local_->GetStatsIfExists(file,opener);
    }
    duckdb::idx_t SeekPosition(duckdb::FileHandle &file) override {
        auto &state=*file.Cast<Handle>().state;
        std::lock_guard<std::mutex> lock(state.mutex);return state.bytes;
    }
    bool OnDiskFile(duckdb::FileHandle &) override { return true; }
    void FileSync(duckdb::FileHandle &file) override {
        auto &handle=file.Cast<Handle>();const auto begin=handle.state->trace->now();
        if(!handle.inner)throw std::runtime_error("memory Shuffle output has no durable sync capability");
        handle.inner->Sync();handle.state->trace->add(handle.state->trace->sync_ns,begin);
        if(handle.state->trace->enabled)handle.state->trace->sync_calls.fetch_add(1,std::memory_order_relaxed);
    }
    void AbortFileWrite(duckdb::FileHandle &file) override {
        auto &handle = file.Cast<Handle>();
        { std::lock_guard<std::mutex> lock(handle.state->mutex); handle.state->aborted = true; }
        handle.state->changed.notify_all();
        if (handle.inner) handle.inner->AbortWrite();
    }
    bool FileExists(const std::string &path, duckdb::optional_ptr<duckdb::FileOpener> opener = nullptr) override {
        {std::lock_guard<std::mutex> lock(registry_->mutex);
            const auto state=registry_->states.find(path);
            if(state!=registry_->states.end() && (state->second->container || state->second->output_store)) {
                std::lock_guard<std::mutex> guard(state->second->mutex);return state->second->opened;
            }}
        return local_->FileExists(path,opener);
    }
private:
    duckdb::unique_ptr<duckdb::FileSystem> local_;
    std::shared_ptr<OutputFingerprintRegistry> registry_;
};
struct OutputFingerprintRegistration {
    std::shared_ptr<OutputFingerprintRegistry> registry;
    std::shared_ptr<OutputWriteTrace> trace=std::make_shared<OutputWriteTrace>();
    std::map<std::string,std::shared_ptr<OutputFingerprintRegistry::State>> states;
    OutputFingerprintRegistration(std::shared_ptr<OutputFingerprintRegistry> value,
                                  const std::vector<std::filesystem::path> &paths, std::function<void()> check,
                                  const std::optional<std::filesystem::path> &container = {},
                                  std::shared_ptr<BlockSinkFactory> output_store = {}) : registry(std::move(value)) {
        std::shared_ptr<OutputFingerprintRegistry::Container> backing;
        if(container) {backing=std::make_shared<OutputFingerprintRegistry::Container>();backing->path=*container;}
        for (const auto &path : paths) {
            if (!states.emplace(path.string(),std::make_shared<OutputFingerprintRegistry::State>()).second)
                throw std::invalid_argument("duplicate output fingerprint path");
        }
        for (const auto &entry : states) {entry.second->check_cancelled=check;entry.second->container=backing;entry.second->trace=trace;entry.second->output_store=output_store;}
        std::lock_guard<std::mutex> lock(registry->mutex);
        for (const auto &entry : states) if (registry->states.count(entry.first))
            throw std::runtime_error("output fingerprint path already active");
        try { for (const auto &entry : states) registry->states.emplace(entry); }
        catch (...) { for (const auto &entry : states) registry->states.erase(entry.first); throw; }
    }
    void abort() {
        for (const auto &entry : states) {
            { std::lock_guard<std::mutex> lock(entry.second->mutex);entry.second->aborted=true; }
            entry.second->changed.notify_all();
        }
    }
    ~OutputFingerprintRegistration() {
        std::lock_guard<std::mutex> lock(registry->mutex);
        for (const auto &entry : states) registry->states.erase(entry.first);
    }
    std::shared_ptr<const ManagedBuffer> buffer(const std::filesystem::path &path) const {
        auto &state=*states.at(path.string());std::lock_guard<std::mutex> lock(state.mutex);
        return state.payload;
    }
    std::pair<std::filesystem::path,uint64_t> location(const std::filesystem::path &path) const {
        const auto &state=*states.at(path.string());
        return {state.container?state.container->path:path,state.offset};
    }
    FileSegmentList segments(const std::filesystem::path &path) const {
        auto &state=*states.at(path.string());std::lock_guard<std::mutex> lock(state.mutex);
        if(!state.container)return {};
        return std::make_shared<const std::vector<FileSegment>>(state.segments);
    }
    FileFingerprint receipt(const std::filesystem::path &path) const {
        auto &state = *states.at(path.string());
        std::lock_guard<std::mutex> lock(state.mutex);
        if (state.aborted || !state.receipt || state.receipt->bytes != state.bytes)
            throw std::runtime_error("output fingerprint not successfully closed");
        return *state.receipt;
    }
};
}
