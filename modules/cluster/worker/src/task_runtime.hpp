#pragma once
#include "attempt_artifacts.hpp"
#include "../../protocol/src/task_replay.hpp"
#include "cancellation_marks.hpp"
#include "lemo/executor/executor.hpp"
#include <deque>
#include <functional>
#include <set>

namespace lemo::worker_detail {
struct RunningAttempt {
    RemoteTask request;
    std::shared_ptr<DuckDBExecutor> executor;
    bool active = false;
};
// Query-scoped replay/status receipt. Execution and artifacts have independent
// owners and are released without discarding the deduplication contract.
struct AttemptReceipt {
    std::shared_ptr<const LogContext> log_context;
    TaskIdentity identity;
    std::string registration;
    TaskReplayProof canonical;
    std::shared_ptr<RunningAttempt> execution;
    std::shared_ptr<AttemptArtifacts> artifacts;
    bool error_reported = false;
    bool is_active() const { return execution && execution->active; }
    std::optional<TaskFailure> failure;
    std::string cancellation_reason;
    const std::string &detail() const {return failure ? failure->message : cancellation_reason;}
    std::string trace_parent;
    uint64_t resource_revision=1;
    const std::string &state() const {return state_;}
    bool cancelled() const {return cancellation_.cancelled();}
    CancellationSource::Token cancellation_token() const {return cancellation_.token();}
    bool registration_retired() const {return registration_retired_;}
    uint64_t executions() const {return executions_;}
private:
    friend class TaskRuntime;
    CancellationSource cancellation_;
    bool registration_retired_=false;
    std::string state_="queued";
    uint64_t executions_=0;
};
// All methods require the existing Worker state lock (or exclusive startup).
// No mutex, thread, filesystem deletion, network publication or engine policy
// belongs here. Receipts outlive execution and await explicit cleanup handoff.
class TaskRuntime {
public:
    using Entry = std::shared_ptr<AttemptReceipt>;
    struct Admission {
        bool stopping, managed, reconciling, resource_ready;
        std::string registration;
        uint32_t slots;
        uint64_t resource_revision;
    };
    struct Accepted {Entry entry;bool inserted;};
    struct Cancellation {std::string state;bool queued;};
    // The caller validates and canonically encodes the same owned request.
    Accepted admit_locked(RemoteTask request,const TaskReplayProof &canonical,const Admission &,
        const std::function<void(AttemptReceipt &,const RemoteTask &)> &context);
    Cancellation cancel_locked(const std::string &key);
    // Fence/cancel only. True acknowledges cleanup already confirmed by the reaper.
    bool close_query_locked(const std::string &query);
    void retire_registration_locked(const std::string &registration,const std::function<void(const std::string &)> &retire_query);
    void shutdown_locked();
    Entry start_next_locked();
    void attach_executor_locked(AttemptReceipt &,std::shared_ptr<DuckDBExecutor>);
    void succeed_locked(AttemptReceipt &);
    void fail_locked(AttemptReceipt &,TaskFailure);
    void execution_exited_locked(AttemptReceipt &);
    // Cleanup must first revoke transport reads, drain metadata readers and
    // successfully delete files. Only then acknowledge receipt reclamation.
    Entry forget_cleaned_locked(const std::string &key);
    void query_cleaned_locked(const std::string &query) {closing_queries_.erase(query);}
    void reap_marks_locked(CancellationMarks::Clock::time_point now) {closed_queries_.reap(now);cancelled_attempts_.reap(now);}
    bool query_closed_locked(const std::string &query) const;
    bool query_marked_closed_locked(const std::string &query) const {return closed_queries_.contains(query);}
    bool has_queued_locked() const {return !queue_.empty();}
    size_t queued_locked() const {return queue_.size();}
    uint32_t running_locked() const;
    bool has_active_query_locked(const std::string &query) const;
    // remote_task_key groups hex-encoded query IDs with a delimiter. With
    // unsigned stage/task/attempt IDs, the all-zero key sorts first.
    struct QueryLookup {
        explicit QueryLookup(const std::string &query) : id(query), first(remote_task_key({query, 0, 0, 0})) {}
        const std::string id, first;
    };
    // Visit under the state lock. Collect deletion keys before unlocking or erasing.
    template<class Visit>
    void for_each_query_receipt_locked(const QueryLookup &query, Visit visit) const {
        auto it = receipts_.lower_bound(query.first);
        for (; it != receipts_.end() && it->second->identity.query_id == query.id; ++it)
            visit(it->first, *it->second);
    }
    bool closing_output_locked(const std::string &key) const;
    uint64_t total_executions_locked() const {return total_executions_;}
    const std::map<std::string,Entry> &receipts_locked() const {return receipts_;}
    const std::map<std::string,std::shared_ptr<RunningAttempt>> &active_locked() const {return running_attempts_;}
    const std::set<std::string> &closing_queries_locked() const {return closing_queries_;}
private:
    void cancel_entry_locked(AttemptReceipt &);
    void release_execution_locked(AttemptReceipt &);
    std::deque<Entry> queue_;
    std::map<std::string,Entry> receipts_;
    std::map<std::string,std::shared_ptr<RunningAttempt>> running_attempts_;
    std::set<std::string> closing_queries_;
    CancellationMarks closed_queries_,cancelled_attempts_;
    uint64_t total_executions_ = 0;
};
} // namespace lemo::worker_detail
