#pragma once
#include <chrono>
#include <cstdint>
#include <exception>
#include <utility>

namespace lemo::catalyst {
// Owner-thread diagnostic accounting only. No plan references or configuration
// cache; the application supplies the optional observer.
class OptimizerAssemblyTrace final {
    using Clock = std::chrono::steady_clock;
public:
    struct Counter { uint64_t ns=0, calls=0, failed=0; };
    struct Record {
        uint64_t begin_steady_ns=0, begin_unix_ns=0, duration_ns=0;
        bool completed=false;
        Counter services, values_expression;
    };
    using Observer = void (*)(const Record &) noexcept;
    class Scope final {
    public:
        explicit Scope(Observer observer) noexcept : previous_(current_) { current_=observer; }
        ~Scope() { current_=previous_; }
        Scope(const Scope &)=delete;
        Scope &operator=(const Scope &)=delete;
    private:
        Observer previous_;
    };
    OptimizerAssemblyTrace() noexcept
        : observer_(current_), previous_(active_), exceptions_(std::uncaught_exceptions()) {
        active_=observer_?this:nullptr;
        if (!observer_) return;
        begin_=Clock::now();
        record_.begin_steady_ns=ticks(begin_.time_since_epoch());
        record_.begin_unix_ns=ticks(std::chrono::system_clock::now().time_since_epoch());
    }
    ~OptimizerAssemblyTrace() noexcept {
        active_=previous_;
        if (!observer_) return;
        record_.duration_ns=ticks(Clock::now()-begin_);
        record_.completed=std::uncaught_exceptions()==exceptions_;
        observer_(record_);
    }
    OptimizerAssemblyTrace(const OptimizerAssemblyTrace &)=delete;
    OptimizerAssemblyTrace &operator=(const OptimizerAssemblyTrace &)=delete;
    template<class Action> static decltype(auto) services(Action &&action) {
        if (!current_ || !active_) return std::forward<Action>(action)();
        Interval interval(active_->record_.services);
        return std::forward<Action>(action)();
    }
    template<class Action> static decltype(auto) values_expression(Action &&action) {
        if (!current_ || !active_) return std::forward<Action>(action)();
        Interval interval(active_->record_.values_expression);
        return std::forward<Action>(action)();
    }
private:
    template<class Duration> static uint64_t ticks(Duration value) noexcept {
        return uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(value).count());
    }
    struct Interval {
        Counter &counter;
        int exceptions=std::uncaught_exceptions();
        Clock::time_point begin=Clock::now();
        explicit Interval(Counter &value) : counter(value) { ++counter.calls; }
        ~Interval() noexcept {
            counter.ns+=ticks(Clock::now()-begin);
            counter.failed+=std::uncaught_exceptions()>exceptions;
        }
    };
    inline static thread_local Observer current_=nullptr;
    inline static thread_local OptimizerAssemblyTrace *active_=nullptr;
    Observer observer_;
    OptimizerAssemblyTrace *previous_;
    int exceptions_;
    Clock::time_point begin_;
    Record record_;
};
} // namespace lemo::catalyst
