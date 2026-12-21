#pragma once
#include "lemo/common/startup_trace.hpp"

namespace lemo::native_read_detail {
// Lexical diagnostic accounting only. No graph reference, cache or new option.
class ValidationTrace final {
    using Clock = std::chrono::steady_clock;
public:
    explicit ValidationTrace(const char *phase) noexcept
        : previous_(current_), enabled_(lemo_query_trace_enabled()), phase_(phase),
          exceptions_(std::uncaught_exceptions()) {
        current_ = enabled_ ? this : nullptr;
        if (enabled_) {
            begin_ = Clock::now();
            unix_begin_ = std::chrono::system_clock::now();
        }
    }
    ~ValidationTrace() noexcept {
        current_ = previous_;
        if (!enabled_) return;
        const auto end = Clock::now();
        log_planning_decision("native_read", "native_read_validation", [&](LogRecord &record) {
            record.field("phase", phase_).field("begin_steady_ns", ticks(begin_.time_since_epoch()))
                .field("begin_unix_ns", ticks(unix_begin_.time_since_epoch()))
                .field("duration_ns", ticks(end - begin_))
                .field("completed", uint64_t(std::uncaught_exceptions() == exceptions_))
                .field("compile_calls", compile_calls_).field("compile_failed", compile_failed_)
                .field("compile_ns", compile_ns_).field("bound_visit_calls", bound_visits_)
                .field("join_output_reuses", join_output_reuses_);
        });
    }
    ValidationTrace(const ValidationTrace &) = delete;
    ValidationTrace &operator=(const ValidationTrace &) = delete;
    class CompileScope final {
    public:
        CompileScope() noexcept : trace_(current_), exceptions_(std::uncaught_exceptions()) {
            if (!trace_) return;
            ++trace_->compile_calls_;
            outer_ = trace_->compile_depth_++ == 0;
            if (outer_) begin_ = Clock::now();
        }
        ~CompileScope() noexcept {
            if (!trace_) return;
            --trace_->compile_depth_;
            trace_->compile_failed_ += std::uncaught_exceptions() > exceptions_;
            if (outer_) trace_->compile_ns_ += ticks(Clock::now() - begin_);
        }
        CompileScope(const CompileScope &) = delete;
        CompileScope &operator=(const CompileScope &) = delete;
    private:
        ValidationTrace *trace_;
        int exceptions_;
        bool outer_ = false;
        Clock::time_point begin_;
    };
    static void reuse_join_output() noexcept { if (current_) ++current_->join_output_reuses_; }
    static void bound_visit() noexcept { if (current_) ++current_->bound_visits_; }
private:
    template<class Duration> static uint64_t ticks(Duration value) noexcept {
        return uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(value).count());
    }
    inline static thread_local ValidationTrace *current_ = nullptr;
    ValidationTrace *previous_;
    bool enabled_;
    const char *phase_;
    int exceptions_;
    Clock::time_point begin_;
    std::chrono::system_clock::time_point unix_begin_;
    uint64_t compile_calls_ = 0, compile_failed_ = 0, compile_ns_ = 0, bound_visits_ = 0;
    uint64_t join_output_reuses_ = 0;
    unsigned compile_depth_ = 0;
};
} // namespace lemo::native_read_detail
