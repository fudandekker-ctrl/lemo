#pragma once
#include "cspark/master/scheduling.hpp"
#include "cspark/master/scheduler_backend.hpp"
#include "cspark/master/task_set_manager.hpp"
#include <map>
#include <memory>
#include <set>
#include <tuple>

namespace cspark {
// Prepared data has been validated but is not selected until the scheduler
// publishes the checkpoint under the current registration fence.
struct PreparedTaskResult {
    std::string publication_sha256;
    std::vector<std::string> output_sha256;
    std::function<void()> selected;
};
struct NetworkSchedulingCallbacks {
    std::function<void()> check_cancelled;
    // Must serialize the action with query cancellation acceptance.
    std::function<void(const std::function<void()> &)> submit_fenced;
    std::function<void(RemoteTask &)> prepare_attempt;
    std::function<PreparedTaskResult(const RemoteTask &, const SchedulingWorker &, const ResultManifest &)> prepare_result;
    std::function<void(const RemoteAttempt &)> event;
    std::function<void(const RemoteAttempt &, const SchedulingWorker &)> timing;
    std::function<void(const TaskIdentity &, const SchedulingWorker &)> profile;
};

// Spark TaskSchedulerImpl subset: owns all active TaskSetManagers in this query.
// The coordinator drives one serialized event pump. Cross-query admission still
// uses the existing master-wide FIFO and authoritative ClusterRegistry ledger.
// Failed Stage Attempts retire independently; DAG events own input repair.
class TaskSchedulerImpl {
public:
    TaskSchedulerImpl(std::string query, std::filesystem::path tasks, NetworkOptions options,
        SchedulingHooks resources, NetworkSchedulingCallbacks callbacks,
        std::unique_ptr<SchedulerBackend> backend = {});
    void initialize(const std::vector<Endpoint> &workers, bool recovering);
    void restore(std::map<std::pair<uint32_t, uint32_t>, uint32_t> next_attempt,
        std::vector<RemoteAttempt> history);
    uint64_t submit_tasks(StageExecutionIdentity execution, std::vector<RemoteTask> requests);
    std::vector<TaskSetEvent> poll();
    std::vector<SchedulingWorker> take_worker_losses();
    ~TaskSchedulerImpl();
    // Isolated compatibility entry point; FetchFailed requires DAGScheduler.
    std::vector<ResultManifest> run(std::vector<RemoteTask> requests, uint64_t stage_round = 0);
    const std::vector<SchedulingNode> &workers() const { return backend_->workers(); }
    const std::vector<RemoteAttempt> &attempts() const { return history_; }
    void invalidate(const TaskIdentity &identity, const std::string &detail);
    void abandon(bool cancelled);
    // Cleanup remains available after cancellation/retirement. Coordinator owns
    // retries and reports confirmation to the authoritative resource ledger.
    bool close_query(size_t worker);
private:
    void withdraw(TaskSetManager &manager);
    friend class TaskSetManager;
    void record(size_t index, const std::string &state, const std::string &detail = {});
    std::string query_;
    bool initialized_ = false, stopped_ = false;
    std::filesystem::path task_directory_;
    NetworkOptions options_;
    SchedulingHooks scheduling_;
    NetworkSchedulingCallbacks callbacks_;
    std::unique_ptr<SchedulerBackend> backend_;
    std::set<std::tuple<std::string, std::string, std::string>> reported_worker_losses_;
    std::vector<SchedulingWorker> worker_losses_;
    uint64_t next_task_set_ = 0;
    std::map<uint32_t, uint64_t> latest_round_;
    std::map<uint64_t, std::shared_ptr<TaskSetManager>> task_sets_;
    std::vector<RemoteAttempt> history_;
    std::map<std::pair<uint32_t, uint32_t>, uint32_t> next_attempt_;
};
} // namespace cspark
