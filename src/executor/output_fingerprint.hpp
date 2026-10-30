#pragma once
#include "cspark/storage/immutable_file.hpp"
#include <duckdb/common/file_system.hpp>
#include <atomic>
#include <map>
#include <optional>
#include <mutex>
#include <condition_variable>
#include <chrono>

namespace cspark::executor_detail {
struct OutputFingerprintRegistry {
    struct State {
        FingerprintStream stream;
        uint64_t bytes = 0;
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
            if (!inner) return;
            try {
                inner->Close(); inner.reset();
                std::lock_guard<std::mutex> lock(state->mutex);
                if (!state->aborted) state->receipt = state->stream.finish();
            } catch (...) {
                { std::lock_guard<std::mutex> lock(state->mutex); state->aborted = true; }
                state->changed.notify_all(); throw;
            }
        }
        ~Handle() override {
            if (inner) {
                { std::lock_guard<std::mutex> lock(state->mutex); state->aborted = true; }
                state->changed.notify_all();
                try { inner->AbortWrite(); } catch (...) {}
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
        if (state->opened) throw std::runtime_error("output fingerprint file reopened");
        state->opened = true;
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
                state.stream.append(data,static_cast<size_t>(bytes));
                state.bytes+=static_cast<uint64_t>(bytes);
            }
            state.changed.notify_all();
            local_->Write(*handle.inner,data,bytes,offset);
        } catch (...) {
            { std::lock_guard<std::mutex> lock(state.mutex); state.aborted=true; }
            state.changed.notify_all();throw;
        }
    }
    duckdb::FileWriteMode GetWriteMode(duckdb::FileHandle &) override { return duckdb::FileWriteMode::CONCURRENT_SEQUENTIAL; }
    int64_t GetFileSize(duckdb::FileHandle &file) override { return file.Cast<Handle>().inner->GetFileSize(); }
    duckdb::timestamp_t GetLastModifiedTime(duckdb::FileHandle &file) override {
        return local_->GetLastModifiedTime(*file.Cast<Handle>().inner);
    }
    duckdb::FileType GetFileType(duckdb::FileHandle &file) override {
        return local_->GetFileType(*file.Cast<Handle>().inner);
    }
    duckdb::FileMetadata Stats(duckdb::FileHandle &file) override {
        return local_->Stats(*file.Cast<Handle>().inner);
    }
    duckdb::optional<duckdb::FileMetadata> GetStatsIfExists(const duckdb::OpenFileInfo &file,
        duckdb::optional_ptr<duckdb::FileOpener> opener = nullptr) override {
        return local_->GetStatsIfExists(file,opener);
    }
    duckdb::idx_t SeekPosition(duckdb::FileHandle &file) override {
        auto &state=*file.Cast<Handle>().state;
        std::lock_guard<std::mutex> lock(state.mutex);return state.bytes;
    }
    bool OnDiskFile(duckdb::FileHandle &) override { return true; }
    void FileSync(duckdb::FileHandle &file) override { file.Cast<Handle>().inner->Sync(); }
    void AbortFileWrite(duckdb::FileHandle &file) override {
        auto &handle = file.Cast<Handle>();
        { std::lock_guard<std::mutex> lock(handle.state->mutex); handle.state->aborted = true; }
        handle.state->changed.notify_all();
        if (handle.inner) handle.inner->AbortWrite();
    }
    bool FileExists(const std::string &path, duckdb::optional_ptr<duckdb::FileOpener> opener = nullptr) override {
        return local_->FileExists(path,opener);
    }
private:
    duckdb::unique_ptr<duckdb::FileSystem> local_;
    std::shared_ptr<OutputFingerprintRegistry> registry_;
};
struct OutputFingerprintRegistration {
    std::shared_ptr<OutputFingerprintRegistry> registry;
    std::map<std::string,std::shared_ptr<OutputFingerprintRegistry::State>> states;
    OutputFingerprintRegistration(std::shared_ptr<OutputFingerprintRegistry> value,
                                  const std::vector<std::filesystem::path> &paths, std::function<void()> check) : registry(std::move(value)) {
        for (const auto &path : paths) {
            if (!states.emplace(path.string(),std::make_shared<OutputFingerprintRegistry::State>()).second)
                throw std::invalid_argument("duplicate output fingerprint path");
        }
        for (const auto &entry : states) entry.second->check_cancelled=check;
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
    FileFingerprint receipt(const std::filesystem::path &path) const {
        auto &state = *states.at(path.string());
        std::lock_guard<std::mutex> lock(state.mutex);
        if (state.aborted || !state.receipt || state.receipt->bytes != state.bytes)
            throw std::runtime_error("output fingerprint not successfully closed");
        return *state.receipt;
    }
};
}
