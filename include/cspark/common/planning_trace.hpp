#pragma once
#include "cspark/common/wall_intervals.hpp"
#include <utility>

namespace cspark {
// Borrow the caller's existing sink only during synchronous compilation.
// This thread-local observation never owns planning or execution state.
class PlanningTraceContext {
public:
    explicit PlanningTraceContext(WallIntervals &sink) noexcept : previous_(current_) {
        current_ = sink.enabled() ? &sink : nullptr;
    }
    PlanningTraceContext(const PlanningTraceContext &) = delete;
    PlanningTraceContext &operator=(const PlanningTraceContext &) = delete;
    ~PlanningTraceContext() noexcept { current_ = previous_; }
    static WallIntervals *current() noexcept { return current_; }
private:
    inline static thread_local WallIntervals *current_ = nullptr;
    WallIntervals *previous_;
};
class PlanningTraceScope {
public:
    explicit PlanningTraceScope(const char *name) noexcept
        : sink_(PlanningTraceContext::current()), name_(name),
          begin_(sink_ ? WallIntervals::Clock::now() : WallIntervals::Clock::time_point{}) {}
    PlanningTraceScope(const PlanningTraceScope &) = delete;
    PlanningTraceScope &operator=(const PlanningTraceScope &) = delete;
    ~PlanningTraceScope() noexcept { stop(); }
    void stop() noexcept {
        if (sink_) { sink_->record(name_, begin_); sink_ = nullptr; }
    }
private:
    WallIntervals *sink_;
    const char *name_;
    WallIntervals::Clock::time_point begin_;
};
template<class F> decltype(auto) trace_planning_call(const char *name, F &&fn) {
    PlanningTraceScope scope(name);
    return std::forward<F>(fn)();
}
}
