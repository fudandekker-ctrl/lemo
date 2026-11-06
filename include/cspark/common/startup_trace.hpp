#pragma once
#include "cspark/common/query_trace.h"
#include "cspark/common/rpc_trace.hpp"
#include "cspark/common/log_record.hpp"
#include <chrono>
#include <exception>
#include <unistd.h>

namespace cspark {
// Trace-only local intervals. Nested intervals are not additive wall time.
class StartupTrace {
public:
    StartupTrace(const char *role, const char *phase) noexcept
        : role_(role), phase_(phase), enabled_(cspark_query_trace_enabled()),
          exceptions_(std::uncaught_exceptions()) {
        if (enabled_) {
            begin_ = Clock::now();
            unix_begin_ = std::chrono::system_clock::now();
        }
    }
    ~StartupTrace() noexcept {
        if (!enabled_) return;
        const auto end = Clock::now();
        capture_log([&] {
            LogRecord record(role_, "startup", "DEBUG", "startup_timing");
            record.field("phase", phase_).field("begin_steady_ns", ticks(begin_))
                .field("begin_unix_ns", ticks(unix_begin_)).field("duration_ns", ticks(end - begin_))
                .field("trace_parent", current_rpc_trace_parent()).field("pid", uint64_t(getpid()))
                .field("completed", uint64_t(std::uncaught_exceptions() == exceptions_));
            emit_log(std::cerr, std::move(record));
        });
    }
    StartupTrace(const StartupTrace &) = delete;
    StartupTrace &operator=(const StartupTrace &) = delete;
private:
    using Clock = std::chrono::steady_clock;
    template<class Duration> static uint64_t ticks(Duration duration) {
        return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(duration).count());
    }
    template<class ClockType> static uint64_t ticks(std::chrono::time_point<ClockType> point) {
        return ticks(point.time_since_epoch());
    }
    const char *role_, *phase_;
    bool enabled_;
    int exceptions_;
    Clock::time_point begin_;
    std::chrono::system_clock::time_point unix_begin_;
};
}
