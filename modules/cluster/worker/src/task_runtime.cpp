#include "task_runtime.hpp"
#include "lemo/common/wire_text.hpp"
#include "lemo/transport/endpoint.hpp"
#include <algorithm>

namespace lemo::worker_detail {
using wire_text::require;
TaskRuntime::Accepted TaskRuntime::admit_locked(RemoteTask request,const TaskReplayProof &canonical,const Admission &admission,
    const std::function<void(AttemptReceipt &,const RemoteTask &)> &context) {
    const auto key=remote_task_key(request.spec.identity);
    if (admission.stopping)throw NetworkError("Worker stopping");
    if (admission.managed && admission.registration.empty()) throw WorkerBusy("worker registration pending");
    if (admission.managed && (admission.reconciling)) throw WorkerBusy("worker registration reconciling");
    if (admission.managed && request.registration != admission.registration) throw NetworkError("cluster registration changed");
    require(!query_closed_locked(request.spec.identity.query_id), "query is closed");
    const auto existing = receipts_.find(key);
    if (existing != receipts_.end()) {
        require(existing->second->canonical == canonical, "same attempt submitted with different payload");
        return {existing->second,false};
    } else {
        const bool pre_cancelled=cancelled_attempts_.contains(key);
        if (!pre_cancelled && (!admission.resource_ready || running_attempts_.size() >= admission.slots)) throw WorkerBusy("worker execution capacity busy");
        auto entry = std::make_shared<AttemptReceipt>();
        entry->resource_revision=admission.resource_revision;
        context(*entry,request);
        entry->identity = request.spec.identity;
        entry->registration = request.registration;
        entry->artifacts = std::make_shared<AttemptArtifacts>();
        entry->canonical = canonical;
        if (pre_cancelled) {
            // Keep replay and cleanup ownership without allocating a running Task.
            cancel_entry_locked(*entry);
        } else {
            entry->execution = std::make_shared<RunningAttempt>();
            entry->execution->request = std::move(request);
        }
        receipts_.emplace(key,entry);
        try {
            if (!pre_cancelled) {
                running_attempts_.emplace(key,entry->execution);
                queue_.push_back(entry);
            }
        } catch (...) {
            running_attempts_.erase(key); receipts_.erase(key);
            throw;
        }
        if(pre_cancelled)cancelled_attempts_.forget(key);
        return {entry,true};
    }
}
bool TaskRuntime::query_closed_locked(const std::string &query) const {
    return closing_queries_.count(query) || closed_queries_.contains(query);
}
void TaskRuntime::release_execution_locked(AttemptReceipt &entry) {
    running_attempts_.erase(remote_task_key(entry.identity));entry.execution.reset();
}
void TaskRuntime::cancel_entry_locked(AttemptReceipt &entry) {
    entry.cancellation_.cancel();
    if(entry.execution && entry.execution->executor)entry.execution->executor->request_stop();
    if(entry.state_=="queued") {
        entry.state_="cancelled";entry.artifacts->request_cleanup_locked();
        if (entry.execution) release_execution_locked(entry);
    }
}
TaskRuntime::Cancellation TaskRuntime::cancel_locked(const std::string &key) {
    const auto found=receipts_.find(key);
    if(found==receipts_.end()) {cancelled_attempts_.remember(key);return {"accepted",false};}
    auto &entry=*found->second;
    if(entry.cancelled())return {"accepted",false};
    if(entry.state_!="queued" && entry.state_!="running")return {"terminal",false};
    const bool queued=entry.state_=="queued";
    if (queued) queue_.erase(std::remove(queue_.begin(),queue_.end(),found->second),queue_.end());
    cancel_entry_locked(entry);
    return {"accepted",queued};
}
bool TaskRuntime::close_query_locked(const std::string &query) {
    const QueryLookup lookup(query); // Validate before changing cancellation marks.
    const bool cleaned=closed_queries_.contains(query) && !closing_queries_.count(query);
    closed_queries_.remember(query);
    if(cleaned)return true;
    closing_queries_.insert(query);
    for_each_query_receipt_locked(lookup, [&](const auto &, AttemptReceipt &entry) {
        cancel_entry_locked(entry);
    });
    queue_.erase(std::remove_if(queue_.begin(),queue_.end(),[&](const auto &entry) {
        return entry->identity.query_id==query;
    }),queue_.end());
    return false;
}
bool TaskRuntime::closing_output_locked(const std::string &key) const {
    if (closing_queries_.empty()) return false;
    // The output_suffix delimiter cannot occur in a remote_task_key.
    const auto port = key.find("-port-");
    if (port == std::string::npos) return false;
    const auto found = receipts_.find(key.substr(0, port));
    return found != receipts_.end() && closing_queries_.count(found->second->identity.query_id);
}
void TaskRuntime::retire_registration_locked(const std::string &registration,
    const std::function<void(const std::string &)> &retire_query) {
    for(auto &item:receipts_) {
        auto &entry=*item.second;if(entry.registration==registration)continue;
        retire_query(entry.identity.query_id);entry.registration_retired_=true;cancel_entry_locked(entry);
    }
    queue_.erase(std::remove_if(queue_.begin(),queue_.end(),[&](const auto &entry) {
        return entry->registration!=registration;
    }),queue_.end());
}
void TaskRuntime::shutdown_locked() {
    for(auto &item:receipts_)if(item.second->is_active() || item.second->state_=="queued")cancel_entry_locked(*item.second);
    queue_.clear();
}
TaskRuntime::Entry TaskRuntime::start_next_locked() {
    auto entry=queue_.front();queue_.pop_front();
    entry->state_="running";entry->execution->active=true;++entry->executions_;++total_executions_;
    return entry;
}
void TaskRuntime::attach_executor_locked(AttemptReceipt &entry,std::shared_ptr<DuckDBExecutor> executor) {
    if(entry.cancelled())throw Cancelled();entry.execution->executor=std::move(executor);
}
void TaskRuntime::succeed_locked(AttemptReceipt &entry) {entry.state_="succeeded";}
void TaskRuntime::fail_locked(AttemptReceipt &entry,TaskFailure failure) {
    if(entry.cancelled()) {
        entry.state_="cancelled";entry.failure.reset();entry.cancellation_reason=std::move(failure.message);return;
    }
    validate_task_failure(failure);
    entry.state_=failure.category==TaskFailureCategory::Fetch ? "fetch_failed" :
        failure.category==TaskFailureCategory::Infrastructure ? "lost" : "failed";
    entry.failure=std::move(failure);entry.cancellation_reason.clear();
}
void TaskRuntime::execution_exited_locked(AttemptReceipt &entry) {
    entry.execution->executor.reset();entry.artifacts->request_cleanup_locked();release_execution_locked(entry);
}
TaskRuntime::Entry TaskRuntime::forget_cleaned_locked(const std::string &key) {
    const auto found=receipts_.find(key);
    if(found==receipts_.end())return {};
    require(!found->second->execution && !found->second->artifacts,
        "Attempt still owns execution or artifacts");
    auto retired=std::move(found->second);receipts_.erase(found);return retired;
}
uint32_t TaskRuntime::running_locked() const {
    uint32_t count=0;for(const auto &entry:running_attempts_)count+=entry.second->active;return count;
}
bool TaskRuntime::has_active_query_locked(const std::string &query) const {
    return std::any_of(running_attempts_.begin(), running_attempts_.end(), [&](const auto &item) {
        return item.second->active && item.second->request.spec.identity.query_id == query;
    });
}
} // namespace lemo::worker_detail
