#pragma once
#include "cspark/common/log_record.hpp"
#include <filesystem>
#include <memory>

namespace cspark {
struct AsyncLogStatus {
    uint64_t accepted=0,rejected=0,write_failures=0,pending_records=0,pending_bytes=0;
};
// Counts and bytes include the in-flight writer. Admission never waits for room
// or for a sink; callbacks must own their captures and never query execution state.
class AsyncLogQueue {
public:
    struct Limits {size_t records=8192,bytes=64ULL*1024*1024;};
    explicit AsyncLogQueue(Limits limits,std::function<void()> flush={});
    ~AsyncLogQueue();
    bool submit(size_t bytes,std::function<void()> action) noexcept;
    void drain(); // Explicit inspection/shutdown only, never a scheduler/Worker path.
    AsyncLogStatus status() const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
class PendingLog {
public:
    explicit PendingLog(LogRecord record);
    explicit PendingLog(std::string text);
    PendingLog(std::function<std::string()> text,size_t bytes);
    const std::string &text() const;
    size_t bytes() const {return bytes_;}
    const LogRecord &record() const {return *record_;}
private:
    std::optional<LogRecord> record_;
    mutable std::string text_;
    mutable std::once_flag encoded_;
    std::function<std::string()> deferred_;
    size_t bytes_;
};
using LogMessage=std::shared_ptr<const PendingLog>;
LogMessage log_message(LogRecord record);
void emit_log(std::ostream &sink,LogMessage message) noexcept;
class AsyncLogFile {
public:
    using ErrorHandler=std::function<void(LogMessage)>;
    AsyncLogFile()=default;
    explicit AsyncLogFile(std::filesystem::path path,size_t tail_bytes=0,ErrorHandler on_error={},size_t rotate_bytes=0) noexcept;
    bool append(LogMessage message) const noexcept;
    bool append(LogRecord record) const noexcept;
    bool append_text(std::string text) const noexcept;
    bool append_deferred(std::function<std::string()> text,size_t bytes) const noexcept;
    std::string tail(size_t bytes) const;
    explicit operator bool() const {return bool(state_);}
private:
    struct State;
    std::shared_ptr<State> state_;
    friend struct LogFileBackend;
    friend bool retire_log_files(std::vector<AsyncLogFile>,std::filesystem::path,std::filesystem::path) noexcept;
};
// Seals these sinks and queues close/archive/removal after their accepted writes.
// directory must contain diagnostic files only, owned exclusively by the caller.
// Rejected retirement removes the spool without waiting; rejection is counted.
bool retire_log_files(std::vector<AsyncLogFile> files,std::filesystem::path directory,
    std::filesystem::path archive={}) noexcept;
void start_logging() noexcept;
std::string logging_status_json(); // No I/O; exposed by Transport.ProcessInfo.
void drain_logging(); // Caller must be outside execution/role locks.
} // namespace cspark
