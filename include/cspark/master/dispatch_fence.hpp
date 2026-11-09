#pragma once
#include "cspark/common/cancellation.hpp"
#include <condition_variable>
#include <functional>
#include <mutex>
#include <memory>
#include <stdexcept>

namespace cspark {
// The execution owner supplies its terminal mutex. This object owns only
// dispatch admission and in-flight call lifetimes, never the query outcome.
template<class Mutex> class BasicDispatchFence {
public:
    explicit BasicDispatchFence(Mutex &terminal_mutex) : mutex_(terminal_mutex) {}
    std::shared_ptr<void> acquire(const std::function<void()> &check_admission = {}) {
        return acquire_impl(check_admission, true);
    }
    // Control threads must yield if the outcome owner is doing terminal I/O.
    std::shared_ptr<void> try_acquire(const std::function<void()> &check_admission = {}) {
        return acquire_impl(check_admission, false);
    }
    void run(const std::function<void()> &send, const std::function<void()> &check_admission = {}) {
        auto permit = acquire(check_admission);
        send();
    }
    // Called by the outcome owner while holding its terminal mutex. Waiting
    // releases that mutex; all concurrent/repeated cancel callers must drain.
    void close_and_wait(std::unique_lock<Mutex> &lock) {
        if (!lock.owns_lock() || lock.mutex() != &mutex_)
            throw std::logic_error("dispatch fence requires terminal lock");
        closed_ = true;
        changed_.wait(lock, [this] { return active_ == 0; });
    }
private:
    struct Permit {
        BasicDispatchFence *owner = nullptr;
        ~Permit() { if (owner) owner->finish(); }
    };
    std::shared_ptr<void> acquire_impl(const std::function<void()> &check_admission, bool wait) {
        auto permit = std::make_shared<Permit>();
        std::unique_lock<Mutex> lock(mutex_, std::defer_lock);
        if (wait) lock.lock();
        else if (!lock.try_lock()) return {};
        if (closed_) throw Cancelled();
        if (check_admission) check_admission();
        ++active_;
        permit->owner = this;
        return permit;
    }
    void finish() {
        bool idle;
        {
            std::lock_guard<Mutex> lock(mutex_);
            idle = --active_ == 0;
        }
        if (idle) changed_.notify_all();
    }
    Mutex &mutex_;
    std::condition_variable_any changed_;
    size_t active_ = 0;
    bool closed_ = false;
};
using DispatchFence = BasicDispatchFence<std::mutex>;
} // namespace cspark
