#pragma once
#include "cspark/common/log_context.hpp"
#include <chrono>
#include <cstdint>
#include <sstream>
#include <locale>
#include <string>
#include <iostream>
#include <initializer_list>
#include <utility>
#include <mutex>
#include <vector>
#include <variant>
#include <functional>
#include <stdexcept>

namespace cspark {
// Encoding only: sink ownership, synchronization and failure policy stay with the caller.
// Every record is one physical line, including when diagnostics contain newlines or NUL.
class LogRecord {
public:
    using Deferred = std::function<std::string()>;
    LogRecord(const char *role, const char *component, const char *level, const char *event) {
        fields_.reserve(24);
        field("log_version", uint64_t(1));
        field("timestamp_ms", static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count()));
        field("level", level).field("role", role).field("component", component).field("event", event);
    }
    LogRecord &field(const char *key, const std::string &value) {
        fields_.push_back({key,value,0}); return *this;
    }
    LogRecord &field(const char *key, uint64_t value) {
        fields_.push_back({key,value,0}); return *this;
    }
    // The closure must own immutable values; retained_bytes includes its payload.
    LogRecord &deferred_field(const char *key, Deferred value, size_t retained_bytes) {
        fields_.push_back({key,std::move(value),retained_bytes});return *this;
    }
    LogRecord &context(const LogContext &value) {
        if (!value.request_id.empty()) field("request_id", value.request_id);
        if (!value.master_session.empty()) field("master_session", value.master_session);
        if (!value.query_id.empty()) field("query_id", value.query_id);
        if (value.stage_id) field("stage_id", *value.stage_id);
        if (value.task_id) field("task_id", *value.task_id);
        if (value.attempt_id) field("attempt_id", *value.attempt_id);
        if (value.stage_round && *value.stage_round) field("stage_round", *value.stage_round);
        if (!value.worker.empty()) field("worker", value.worker);
        if (!value.worker_id.empty()) field("worker_id", value.worker_id);
        if (!value.incarnation.empty()) field("incarnation", value.incarnation);
        if (!value.registration.empty()) field("registration", value.registration);
        if (!value.cursor_id.empty()) field("cursor_id", value.cursor_id);
        if (!value.operation_id.empty()) field("operation_id", value.operation_id);
        return *this;
    }
    size_t retained_bytes() const {
        size_t bytes=sizeof(*this)+fields_.capacity()*sizeof(Field)+256;
        for(const auto &field:fields_) {
            bytes+=field.key.capacity()+32;
            if(const auto *text=std::get_if<std::string>(&field.value))bytes+=text->capacity()*7;
            else if(std::holds_alternative<Deferred>(field.value))bytes+=field.retained_bytes*7;
        }
        return bytes;
    }
    LogRecord relabel(const char *level,const char *event) const {
        auto result=*this;
        for(auto &field:result.fields_) {
            if(field.key=="level")field.value=std::string(level);
            if(field.key=="event")field.value=std::string(event);
        }
        return result;
    }
    std::string str() const {
        std::ostringstream out;out.imbue(std::locale::classic());out<<'{';bool first=true;
        for(const auto &field:fields_) {
            if(!first)out<<',';first=false;quote(out,field.key);out<<':';
            if(const auto *text=std::get_if<std::string>(&field.value))quote(out,*text);
            else if(const auto *number=std::get_if<uint64_t>(&field.value))out<<*number;
            else quote(out,std::get<Deferred>(field.value)());
        }
        out<<'}';return out.str();
    }
private:
    struct Field {std::string key;std::variant<std::string,uint64_t,Deferred> value;size_t retained_bytes;};
    static void quote(std::ostream &out,const std::string &value) {
        constexpr char hex[]="0123456789abcdef";out<<'"';
        for(unsigned char c:value) {
            if(c=='"' || c=='\\')out<<'\\'<<static_cast<char>(c);
            else if(c<0x20)out<<"\\u00"<<hex[c>>4]<<hex[c&15];
            else out<<static_cast<char>(c);
        }
        out<<'"';
    }
    std::vector<Field> fields_;
};
// Serialize process sinks together: stdout and stderr may be redirected to the
// same file. Preserve each caller's flushing policy and failure handling.
inline std::mutex &log_output_mutex() {static std::mutex mutex;return mutex;}
inline void write_log_line(std::ostream &sink, const std::string &line, bool flush = false) {
    const auto framed = line + '\n';
    std::lock_guard<std::mutex> guard(log_output_mutex());
    // Different standard streams can buffer fragments independently even when
    // redirected to one descriptor. Drain the old stream before switching.
    static std::ostream *previous_process_sink = nullptr;
    if (&sink == &std::cout || &sink == &std::cerr || &sink == &std::clog) {
        if (previous_process_sink && previous_process_sink != &sink) previous_process_sink->flush();
        previous_process_sink = &sink;
    }
    sink.write(framed.data(), static_cast<std::streamsize>(framed.size()));
    if (flush) sink.flush();
}
inline void flush_log_streams() {
    std::lock_guard<std::mutex> guard(log_output_mutex());
    std::cout.flush();std::clog.flush();std::cerr.flush();
    if(!std::cout || !std::clog || !std::cerr)throw std::runtime_error("process log flush failed");
}
void note_log_capture_failure() noexcept;
template<class F> void capture_log(F &&action) noexcept {
    try {action();}catch(...) {note_log_capture_failure();}
}
// Runtime diagnostics enqueue owned values; only protocol/CLI output uses the
// synchronous write_log_line above. Definitions live in common/async_log.cpp.
void emit_log(std::ostream &sink,LogRecord record) noexcept;
void log_stderr(const char *role,const char *component,const char *level,
    const char *event,const std::string &message,
    std::initializer_list<std::pair<const char *,std::string>> fields={},
    const LogContext &context={}) noexcept;
} // namespace cspark
