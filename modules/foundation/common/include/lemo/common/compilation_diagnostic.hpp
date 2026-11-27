#pragma once
#include "lemo/common/log_record.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/common/compilation_diagnostic_scope.hpp"
#include <exception>
#include <functional>
#include <string>

namespace lemo {
namespace compilation_diagnostic_detail { void report(Frame &,const std::exception *,const char *) noexcept; }
// Stack-only diagnostic frames. No plan, exception or callback escapes the
// synchronous call; only detached bounded strings reach the async logger.
class CompilationDiagnosticScope {
public:
    using Sink = std::function<void(LogRecord)>;
    explicit CompilationDiagnosticScope(const LogContext &context, const Sink &sink = {}) noexcept
        : previous_(current_), previous_observer_(compilation_diagnostic_detail::observer) {
        try { context_=context;sink_=sink; }
        catch (...) { context_={};sink_={};enabled_=false;note_log_capture_failure(); }
        current_=this;compilation_diagnostic_detail::observer=&compilation_diagnostic_detail::report;
    }
    ~CompilationDiagnosticScope() { current_=previous_; compilation_diagnostic_detail::observer=previous_observer_; }
    CompilationDiagnosticScope(const CompilationDiagnosticScope &) = delete;
    CompilationDiagnosticScope &operator=(const CompilationDiagnosticScope &) = delete;
    static LogContext context() { return current_ ? current_->context_ : LogContext{}; }
    static LogContext capture_context() noexcept {
        try { return context(); }
        catch (...) {note_log_capture_failure();return {};}
    }
    static void emit(LogRecord record) {
        if (current_ && !current_->enabled_) return;
        if (current_ && current_->sink_) current_->sink_(std::move(record));
        else emit_log(std::clog,std::move(record));
    }
private:
    inline static thread_local CompilationDiagnosticScope *current_=nullptr;
    CompilationDiagnosticScope *previous_;
    compilation_diagnostic_detail::Observer previous_observer_;
    LogContext context_;
    Sink sink_;
    bool enabled_=true;
};
namespace compilation_diagnostic_detail {
inline std::string bounded(std::string text, size_t limit=512) {
    if (text.size()>limit) {
        size_t boundary=limit;
        while (boundary && (static_cast<unsigned char>(text[boundary])&0xc0)==0x80) --boundary;
        text.resize(boundary);text+="...[truncated]";
    }
    return text;
}
inline void report(Frame &frame,const std::exception *error,const char *message) noexcept {
    if (error && dynamic_cast<const Cancelled *>(error)) return;
    if (frame.reported) return;
    for (auto *p=&frame;p;p=p->parent) p->reported=true;
    capture_log([&] {
        std::string path;
        size_t depth=0;
        bool truncated=std::char_traits<char>::length(message)>4096, incomplete=false;
        for (auto *p=&frame;p && depth++<32;p=p->parent) {
            std::string detail;
            try {detail=p->describe(p->description);}
            catch (...) {detail="diagnostic unavailable";incomplete=true;note_log_capture_failure();}
            truncated |= detail.size()>512;
            const auto entry=std::string(p->phase)+"{"+bounded(std::move(detail))+"}";
            path=entry+(path.empty()?"":" -> ")+path;
        }
        truncated |= depth>32 || path.size()>8192;
        std::string file=frame.file;
        const auto modules=file.find("modules/");if(modules!=std::string::npos)file.erase(0,modules);
        LogRecord record("master","query_compilation","ERROR","compilation_failure");
        record.context(CompilationDiagnosticScope::context()).field("message",bounded(message,4096))
            .field("phase",frame.phase).field("reason_code",frame.phase)
            .field("diagnostic_path",bounded(std::move(path),8192)).field("context_truncated",uint64_t(truncated)).field("context_incomplete",uint64_t(incomplete))
            .field("source_file",file).field("source_line",uint64_t(frame.line));
        CompilationDiagnosticScope::emit(std::move(record));
    });
}
}
template<class Factory> LogContext capture_compilation_log_context(Factory &&factory) noexcept {
    try {return std::forward<Factory>(factory)();}
    catch (...) {note_log_capture_failure();return {};}
}
// Failure-path setup is protected too: copying diagnostic identity/sinks must
// never replace the exception whose constructor/activation just failed.
inline void record_compilation_failure(const LogContext &context,const char *phase,
        const char *file,int line,const std::exception *error,const char *message,
        const CompilationDiagnosticScope::Sink &sink = {}) noexcept {
    capture_log([&] {
        CompilationDiagnosticScope scope(context,sink);
        compilation_diagnostic_detail::Frame frame{compilation_diagnostic_detail::current,
            phase,file,line,false,nullptr,[](const void *) {return std::string();}};
        compilation_diagnostic_detail::report(frame,error,message);
    });
}
}
