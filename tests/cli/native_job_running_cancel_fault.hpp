#pragma once
#include "cspark/protocol/remote_task.hpp"
#include <condition_variable>
#include <filesystem>
#include <utility>
#include <mutex>
#include <memory>
#include <chrono>
#include <stdexcept>

namespace cspark::test::native_job_cancel {
// Test-host boundary only: suspend after a real final output batch was appended,
// outside the Worker state mutex. Production libraries contain no gate.
class BatchGate {
public:
    explicit BatchGate(TaskIdentity value) : identity(std::move(value)), key(remote_task_key(identity)) {}
    const TaskIdentity identity;
    const std::string key;
    void appended(const std::filesystem::path &committed, size_t rows) {
        if (!rows || committed.parent_path().filename()!=key) return;
        std::unique_lock<std::mutex> lock(mutex_);
        if (entered_) return;
        entered_=true;changed_.notify_all();
        if (!changed_.wait_for(lock,std::chrono::seconds(20),[&]{return released_;})) {
            timed_out_=true;
            throw std::runtime_error("native Job running output gate timed out");
        }
    }
    void wait() {
        std::unique_lock<std::mutex> lock(mutex_);
        if (!changed_.wait_for(lock,std::chrono::seconds(10),[&]{return entered_;}))
            throw std::runtime_error("native final Task did not append a real output batch");
    }
    void release() { std::lock_guard<std::mutex> lock(mutex_);released_=true;changed_.notify_all(); }
    bool timed_out() const { std::lock_guard<std::mutex> lock(mutex_);return timed_out_; }
private:
    mutable std::mutex mutex_;
    std::condition_variable changed_;
    bool entered_=false,released_=false,timed_out_=false;
};
extern std::shared_ptr<BatchGate> current_gate;
class GateScope {
public:
    explicit GateScope(std::shared_ptr<BatchGate> value) : gate_(std::move(value)) {
        std::atomic_store(&current_gate,gate_);
    }
    ~GateScope() { gate_->release();std::atomic_store(&current_gate,std::shared_ptr<BatchGate>{}); }
private:
    const std::shared_ptr<BatchGate> gate_;
};
}
