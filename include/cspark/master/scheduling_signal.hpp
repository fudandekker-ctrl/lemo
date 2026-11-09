#pragma once
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <vector>

namespace cspark {
// Internal wake hints only. Subscribers must only signal an independent mailbox,
// never enter a role or acquire its state lock. Tokens own subscription lifetime.
class SchedulingSignal {
public:
    std::shared_ptr<void> subscribe(std::function<void()> wake) {
        auto entry = std::make_shared<std::function<void()>>(std::move(wake));
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = subscribers_.begin(); it != subscribers_.end();)
            if (it->expired()) it = subscribers_.erase(it); else ++it;
        subscribers_.push_back(entry);
        return entry;
    }
    void notify() noexcept {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = subscribers_.begin(); it != subscribers_.end();) {
            if (auto entry = it->lock()) {
                try { (*entry)(); } catch (...) {}
                ++it;
            } else it = subscribers_.erase(it);
        }
    }
private:
    std::mutex mutex_;
    std::vector<std::weak_ptr<std::function<void()>>> subscribers_;
};

// A persistent generation closes notification-before-wait and wait-entry races.
class SchedulingEvent {
public:
    using Clock = std::chrono::steady_clock;
    uint64_t version() { std::lock_guard<std::mutex> lock(mutex_); return version_; }
    void notify() {
        { std::lock_guard<std::mutex> lock(mutex_); ++version_; }
        changed_.notify_all();
    }
    void wait(uint64_t &seen, Clock::time_point until = Clock::time_point::max()) {
        std::unique_lock<std::mutex> lock(mutex_);
        if (until == Clock::time_point::max()) changed_.wait(lock, [&] { return version_ != seen; });
        else changed_.wait_until(lock, until, [&] { return version_ != seen; });
        seen = version_;
    }
private:
    std::mutex mutex_;
    std::condition_variable changed_;
    uint64_t version_ = 0;
};

// Register contention before retrying: an unlock between the two attempts either
// sends a hint or lets the second attempt acquire. Notifications run after unlock.
template<class Mutex> class SchedulingMutex {
public:
    void set_wake(std::function<void()> wake) { wake_ = std::move(wake); }
    void request_notification() noexcept { notify_.store(true); }
    void lock() { mutex_.lock(); }
    bool try_lock() {
        if (mutex_.try_lock()) return true;
        request_notification();
        return mutex_.try_lock();
    }
    void unlock() {
        mutex_.unlock();
        if (notify_.exchange(false) && wake_) {
            try { wake_(); } catch (...) {}
        }
    }
private:
    Mutex mutex_;
    std::atomic<bool> notify_{false};
    std::function<void()> wake_;
};
} // namespace cspark
