#pragma once
#include "lemo/protocol/remote_task.hpp"
#include "lemo/rdd/task_context.hpp"
#include <condition_variable>
#include <filesystem>
#include <utility>
#include <mutex>
#include <memory>
#include <chrono>
#include <stdexcept>

namespace lemo::test::native_job_cancel {
// Test-host boundary only: suspend after a real final output batch was appended,
// outside the Worker state mutex. Production libraries contain no gate.
class BatchGate : public std::enable_shared_from_this<BatchGate> {
public:
    explicit BatchGate(TaskIdentity value, bool listener_errors=false, bool require_context=true)
        : identity(std::move(value)), key(remote_task_key(identity)), listener_errors_(listener_errors),require_context_(require_context) {}
    const TaskIdentity identity;
    const std::string key;
    void appended(const std::filesystem::path &committed, size_t rows, const std::weak_ptr<TaskContext> &owner) {
        if (!rows || committed.parent_path().filename()!=key) return;
        std::unique_lock<std::mutex> lock(mutex_);
        if (entered_) return;
        if (require_context_) {
            const auto context = owner.lock();
            if (!context || context->domain()!=TaskContextDomain::NativeExecution)
                throw std::runtime_error("Worker writer lost its native TaskContext");
            const auto *actual=context->native_execution_identity();
            if (!actual || actual->query_id!=identity.query_id || actual->stage_id!=identity.stage_id ||
                actual->task_id!=identity.task_id || actual->attempt_id!=identity.attempt_id)
                throw std::runtime_error("real Worker Context differs from canonical Attempt");
            observed_context_ = owner;
            const auto self=shared_from_this();
            context->add_task_failure_listener([self](TaskContext &current,std::exception_ptr error) {
                if (TaskContext::get()!=&current || !error)throw std::runtime_error("failure callback lost original Context");
                {std::lock_guard<std::mutex> guard(self->mutex_);++self->failures_;}
                if (self->listener_errors_)throw std::runtime_error("native-context-failure-attachment");
            });
            context->add_task_completion_listener([self](TaskContext &current) {
                if (TaskContext::get()!=&current)throw std::runtime_error("completion callback lost original Context");
                {std::lock_guard<std::mutex> guard(self->mutex_);++self->completions_;}
                if (self->listener_errors_)throw std::runtime_error("native-context-completion-attachment");
            });
        }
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
    std::shared_ptr<TaskContext> retain_context() const {
        std::lock_guard<std::mutex> lock(mutex_);return observed_context_.lock();
    }
    bool callbacks_finished(bool failed) const {
        std::lock_guard<std::mutex> lock(mutex_);
        return completions_==1 && failures_==size_t(failed) && observed_context_.expired();
    }
    bool timed_out() const { std::lock_guard<std::mutex> lock(mutex_);return timed_out_; }
private:
    mutable std::mutex mutex_;
    std::condition_variable changed_;
    bool entered_=false,released_=false,timed_out_=false;
    const bool listener_errors_,require_context_;
    size_t failures_=0,completions_=0;
    std::weak_ptr<TaskContext> observed_context_;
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
