#pragma once
#include <condition_variable>
#include <deque>
#include <functional>
#include <future>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

namespace cspark {
// Bounded work admission never waits on the scheduler thread. Futures contain
// immutable replies; only the scheduler may apply them to Task/Attempt state.
class AsyncWorkPool {
public:
    explicit AsyncWorkPool(size_t threads, size_t capacity = 256) : capacity_(capacity) {
        try {
            for (size_t i = 0; i < threads; ++i) threads_.emplace_back([this] {
                while (true) {
                    std::function<void()> work, capacity;
                    {
                        std::unique_lock<std::mutex> lock(mutex_);
                        wake_.wait(lock, [this] { return stopping_ || !queue_.empty(); });
                        if (queue_.empty()) return;
                        work = std::move(queue_.front()); queue_.pop_front(); capacity = capacity_available_;
                    }
                    if (capacity) { try { capacity(); } catch (...) {} }
                    work();
                }
            });
        } catch (...) { stop(); throw; }
    }
    ~AsyncWorkPool() { stop(); }
    void set_capacity_wake(std::function<void()> wake) {
        std::lock_guard<std::mutex> lock(mutex_); capacity_available_ = std::move(wake);
    }
    template<class F> auto submit(F action, std::function<void()> completed = {}) -> std::optional<std::future<decltype(action())>> {
        using Result = decltype(action());
        auto work = std::make_shared<std::packaged_task<Result()>>(std::move(action));
        auto result = work->get_future();
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (stopping_ || queue_.size() >= capacity_) return {};
            queue_.emplace_back([work, completed = std::move(completed)] {
                (*work)(); // The future must become ready before notifying its consumer.
                try { if (completed) completed(); } catch (...) {} // A wake hint cannot change the reply.
            });
        }
        wake_.notify_one();
        return std::optional<std::future<Result>>(std::move(result));
    }
private:
    void stop() {
        { std::lock_guard<std::mutex> lock(mutex_); stopping_ = true; }
        wake_.notify_all();
        for (auto &thread : threads_) if (thread.joinable()) thread.join();
    }
    std::function<void()> capacity_available_;
    size_t capacity_;
    std::mutex mutex_;
    std::condition_variable wake_;
    bool stopping_ = false;
    std::deque<std::function<void()>> queue_;
    std::vector<std::thread> threads_;
};
template<class T> bool reply_ready(std::future<T> &reply) {
    return reply.valid() && reply.wait_for(std::chrono::seconds(0)) == std::future_status::ready;
}
} // namespace cspark
