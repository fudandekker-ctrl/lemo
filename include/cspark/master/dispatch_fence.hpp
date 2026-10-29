#pragma once
#include "cspark/common/cancellation.hpp"
#include <condition_variable>
#include <functional>
#include <mutex>
#include <stdexcept>

namespace cspark {
// The execution owner supplies its terminal mutex. This object owns only
// dispatch admission and in-flight call lifetimes, never the query outcome.
class DispatchFence {
public:
    explicit DispatchFence(std::mutex &terminal_mutex) : mutex_(terminal_mutex) {}
    void run(const std::function<void()> &send, const std::function<void()> &check_admission = {}) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_) throw Cancelled();
            if (check_admission) check_admission();
            ++active_;
        }
        struct Permit {
            DispatchFence &owner;
            ~Permit() { owner.finish(); }
        } permit{*this};
        send();
    }
    // Called by the outcome owner while holding its terminal mutex. Waiting
    // releases that mutex; all concurrent/repeated cancel callers must drain.
    void close_and_wait(std::unique_lock<std::mutex> &lock) {
        if (!lock.owns_lock() || lock.mutex() != &mutex_)
            throw std::logic_error("dispatch fence requires terminal lock");
        closed_ = true;
        changed_.wait(lock, [this] { return active_ == 0; });
    }
private:
    void finish() {
        bool idle;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            idle = --active_ == 0;
        }
        if (idle) changed_.notify_all();
    }
    std::mutex &mutex_;
    std::condition_variable changed_;
    size_t active_ = 0;
    bool closed_ = false;
};
} // namespace cspark
