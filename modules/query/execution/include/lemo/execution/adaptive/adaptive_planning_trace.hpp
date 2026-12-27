#pragma once
#include <chrono>
#include <cstdint>
#include <exception>

namespace lemo::execution::adaptive {
// The planning owner installs an observer for a synchronous turn. Names are
// borrowed for the callback only. No logging or service dependency here.
class AdaptivePlanningTrace final {
public:
    struct Record {
        const char *phase;
        const char *rule;
        uint64_t begin_steady_ns, begin_unix_ns, duration_ns;
        bool completed;
    };
    using Observer = void (*)(const Record &, void *) noexcept;
    class Scope final {
    public:
        explicit Scope(Observer observer, void *context = nullptr) noexcept
            : observer_(observer), context_(context), previous_(current_) {
            current_ = observer ? this : nullptr;
        }
        ~Scope() { current_ = previous_; }
        Scope(const Scope &) = delete;
        Scope &operator=(const Scope &) = delete;
    private:
        friend class AdaptivePlanningTrace;
        Observer observer_;
        void *context_;
        Scope *previous_;
    };
    static bool enabled() noexcept { return current_ != nullptr; }
    explicit AdaptivePlanningTrace(const char *phase, const char *rule = nullptr) noexcept
        : scope_(current_), phase_(phase), rule_(rule) {
        if (!scope_) return;
        exceptions_ = std::uncaught_exceptions();
        begin_ = Clock::now();
        unix_begin_ = std::chrono::system_clock::now();
    }
    ~AdaptivePlanningTrace() noexcept {
        if (!scope_) return;
        const auto end = Clock::now();
        scope_->observer_({phase_, rule_, ticks(begin_.time_since_epoch()), ticks(unix_begin_.time_since_epoch()),
            ticks(end - begin_), std::uncaught_exceptions() == exceptions_}, scope_->context_);
    }
    AdaptivePlanningTrace(const AdaptivePlanningTrace &) = delete;
    AdaptivePlanningTrace &operator=(const AdaptivePlanningTrace &) = delete;
private:
    using Clock = std::chrono::steady_clock;
    template<class Duration> static uint64_t ticks(Duration duration) noexcept {
        return uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(duration).count());
    }
    inline static thread_local Scope *current_ = nullptr;
    Scope *scope_;
    const char *phase_, *rule_;
    int exceptions_ = 0;
    Clock::time_point begin_;
    std::chrono::system_clock::time_point unix_begin_;
};
} // namespace lemo::execution::adaptive
