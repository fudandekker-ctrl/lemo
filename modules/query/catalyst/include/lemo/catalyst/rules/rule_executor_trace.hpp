#pragma once
#include <array>
#include <chrono>
#include <cstdint>
#include <cstddef>
#include <exception>
#include <string>
#include <utility>

namespace lemo::catalyst {
// Pure diagnostic values. The application installs a lexical, owner-thread
// observer; Catalyst has no logging, process configuration or service dependency.
class RuleExecutorTrace final {
public:
    enum class Phase : std::size_t { Apply, Compare, Validate };
    struct Counter { uint64_t ns = 0, calls = 0, failed = 0; };
    struct Record {
        std::string executor;
        uint64_t begin_steady_ns = 0, begin_unix_ns = 0, duration_ns = 0;
        bool completed = false;
        std::array<Counter, 3> counters{};
    };
    using Observer = void (*)(const Record &) noexcept;
    class Scope final {
    public:
        explicit Scope(Observer observer) noexcept : previous_(current_) { current_ = observer; }
        ~Scope() { current_ = previous_; }
        Scope(const Scope &) = delete;
        Scope &operator=(const Scope &) = delete;
    private:
        Observer previous_;
    };
    template<class Name>
    explicit RuleExecutorTrace(Name &&name) noexcept : observer_(current_) {
        if (!observer_) return;
        try {
            record_.executor = name();
            exceptions_ = std::uncaught_exceptions();
            begin_ = Clock::now();
            record_.begin_steady_ns = ticks(begin_.time_since_epoch());
            record_.begin_unix_ns = ticks(std::chrono::system_clock::now().time_since_epoch());
        } catch (...) { observer_ = nullptr; }
    }
    ~RuleExecutorTrace() noexcept {
        if (!observer_) return;
        record_.duration_ns = ticks(Clock::now() - begin_);
        record_.completed = std::uncaught_exceptions() == exceptions_;
        observer_(record_);
    }
    RuleExecutorTrace(const RuleExecutorTrace &) = delete;
    RuleExecutorTrace &operator=(const RuleExecutorTrace &) = delete;
    template<class Action> decltype(auto) measure(Phase phase, Action &&action) {
        if (!observer_) return std::forward<Action>(action)();
        Interval interval(record_.counters[std::size_t(phase)]);
        return std::forward<Action>(action)();
    }
private:
    using Clock = std::chrono::steady_clock;
    template<class Duration> static uint64_t ticks(Duration value) {
        return uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(value).count());
    }
    struct Interval {
        Counter &counter;
        int exceptions = std::uncaught_exceptions();
        Clock::time_point begin = Clock::now();
        explicit Interval(Counter &value) : counter(value) { ++counter.calls; }
        ~Interval() noexcept {
            counter.ns += ticks(Clock::now() - begin);
            counter.failed += std::uncaught_exceptions() > exceptions;
        }
    };
    inline static thread_local Observer current_ = nullptr;
    Observer observer_;
    int exceptions_ = 0;
    Clock::time_point begin_;
    Record record_;
};
} // namespace lemo::catalyst
