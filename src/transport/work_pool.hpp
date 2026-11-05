#pragma once
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

namespace cspark::transport_detail {
class WorkPool {
public:
    explicit WorkPool(size_t count, size_t limit = 32)
        : WorkPool(count,limit,[](auto action) {return std::thread(std::move(action));}) {}
    // Internal launcher seam keeps resource-failure injection in contract tests.
    template<class Launch> WorkPool(size_t count,size_t limit,Launch launch) : pending_limit_(limit) {
        threads_.reserve(count);
        try {
            for (size_t i = 0; i < count; ++i) threads_.push_back(launch([this] {
                while (true) {
                    std::function<void()> work;
                    {
                        std::unique_lock<std::mutex> lock(mutex_);
                        ready_.wait(lock, [&] { return stopped_ || !queue_.empty(); });
                        if (queue_.empty()) return;
                        work = std::move(queue_.front()); queue_.pop_front(); ++running_;
                    }
                    work();
                    {
                        std::lock_guard<std::mutex> lock(mutex_);
                        --running_;
                        if (queue_.empty() && !running_) idle_.notify_all();
                    }
                }
            }));
        } catch (...) { stop(); throw; }
    }
    bool submit(std::function<void()> work) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopped_ || queue_.size() >= pending_limit_) return false;
        queue_.push_back(std::move(work)); ready_.notify_one(); return true;
    }
    // At most one finalizer per admitted file stream; finalizers release its
    // admission slot and must not be rejected by the ordinary work queue.
    void finalize(std::function<void()> work) {
        std::lock_guard<std::mutex> lock(mutex_);
        queue_.push_front(std::move(work)); ready_.notify_one();
    }
    void wait_idle() {
        std::unique_lock<std::mutex> lock(mutex_);
        idle_.wait(lock, [&] { return queue_.empty() && !running_; });
    }
    ~WorkPool() { stop(); }
private:
    void stop() {
        { std::lock_guard<std::mutex> lock(mutex_); stopped_ = true; }
        ready_.notify_all();
        for (auto &thread : threads_) if (thread.joinable()) thread.join();
    }
    size_t pending_limit_;
    std::mutex mutex_;
    std::condition_variable ready_, idle_;
    std::deque<std::function<void()>> queue_;
    std::vector<std::thread> threads_;
    bool stopped_ = false;
    size_t running_ = 0;
};
} // namespace cspark::transport_detail
