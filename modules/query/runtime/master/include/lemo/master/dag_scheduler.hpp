#pragma once
#include "lemo/master/task_scheduler.hpp"
#include "lemo/master/stage_outputs.hpp"
#include "lemo/master/optional_preparation.hpp"
#include <set>

namespace lemo {
// Spark DAGScheduler subset. One query-local Stage record owns dependency,
// task-domain, round and lifecycle facts on the serialized event pump.
// Callers serialize access. Value-plan callers retain their borrowed plan;
// the runtime version constructor owns its immutable definition reference.
class DAGScheduler {
public:
    struct Callbacks {
        std::function<RemoteTask(const PlanStage &, const PlanTask &)> make_task;
        // Returns a factory sharing a fixed plan and selected-output generation.
        std::function<std::function<RemoteTask(const TaskIdentity &)>(const PlanStage &)> make_task_factory;
        // Optional observer; output/scheduler owners perform invalidation.
        std::function<void(const TaskIdentity &, const std::string &)> invalidated;
        std::function<bool(uint32_t)> versioned_scan_dependency;
        std::function<void(uint32_t)> completed;
        std::function<void(uint32_t, uint64_t)> committed;
        std::function<std::vector<uint32_t>(const SchedulingWorker &)> worker_lost;
        std::function<void(uint32_t)> prepare;
        // Observe the exact prepared domain before its first/next round begins.
        // The owner may register source metadata, never select outputs or rounds.
        std::function<void(const PlanStage &, uint64_t, const std::vector<uint32_t> &)> before_begin;
        // Nonblocking, optional admission hint on the serialized control turn.
        // No Worker resources are reserved while delayed. The DAG bounds the
        // first deadline and resumes the original path when it expires.
        std::function<std::optional<OptionalPreparation::Time>(uint32_t)> optional_preparation;
    };
    DAGScheduler(const ExecutionPlan &plan, StageOutputTracker &outputs);
    DAGScheduler(std::shared_ptr<const ExecutionPlanSnapshot> plan, StageOutputTracker &outputs, AsyncLogFile history = {});
    // Prepare/check task domains before the Coordinator installs output state.
    // The callback runs synchronously on the same serialized control turn; it
    // must not reenter this DAG. Failure propagates and terminates the query.
    // After it returns, task domains are installed without further allocation.
    void replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages,
        const std::function<void()> &install_outputs);
    void replace_unstarted_tasks(std::shared_ptr<const ExecutionPlanSnapshot> plan, const std::vector<uint32_t> &stages,
        const std::function<void()> &install_outputs);
    // Source-selected next graph. Existing running/completed/attempted records
    // retain exact definitions; only never-started suffix records may change.
    // The caller also installs its Job/compilation witnesses in this callback.
    void replace_unstarted_graph(const ValidatedAdaptivePlan &, const std::vector<uint32_t> &revised,
        const std::function<void()> &install_outputs);
    // Event-loop entry points: submit ready work, then consume one delivered
    // batch. Neither waits nor polls the backend. The caller serializes them.
    bool finished() const;
    void submit_ready(TaskSchedulerQuery &scheduler, const Callbacks &callbacks);
    void handle_events(TaskSchedulerQuery &scheduler, const Callbacks &callbacks,
        const std::vector<TaskSetEvent> &events, const std::vector<SchedulingWorker> &losses);
    // Coordinator driver for initial execution and output-loss repair, using
    // the same submit/consume transitions and query-owned event mailbox.
    void run(TaskSchedulerQuery &scheduler, const Callbacks &callbacks);
    // Execute only the dependency closure of these real Exchange producers.
    // The SQL owner retains outputs; this does not publish a Result or cancel
    // the never-submitted suffix. Recovery uses the same event pump.
    void run_exchanges(TaskSchedulerQuery &scheduler, const Callbacks &callbacks,
        const std::set<uint32_t> &producers);
    // Caller-driven query shutdown seals Stage facts and future installations,
    // dispatch and event consumption; TaskSet cleanup stays with the scheduler.
    void abort(bool cancelled);
    bool output_lost(const TaskIdentity &identity, TaskSchedulerQuery &scheduler,
                     const Callbacks &callbacks, const std::string &detail);
private:
    void initialize_stages();
    std::optional<uint32_t> apply_fetch_failure(const TaskSetEvent &event, TaskSchedulerQuery &scheduler,
        const Callbacks &callbacks);
    void defer_fetch_recovery(uint32_t consumer, std::optional<uint32_t> producer);
    std::optional<OptionalPreparation::Time> resubmit_at_;
    std::set<uint32_t> resubmit_stages_;
    OptionalPreparation::Time next_preparation_ = OptionalPreparation::Time::max();
    enum class State { Waiting, Running, Completed, Failed, Cancelled };
    void set_state(uint32_t stage, State state, const std::string &detail = {}, const TaskSetEvent *event = nullptr);
    struct Stage {
        std::set<uint32_t> parents, tasks;
        uint64_t round = 0;
        // Budget belongs to this DAG Stage record, independently of SQL-wide
        // round identity allocation and of consecutive FetchFailed rounds.
        uint32_t attempts = 0;
        std::set<uint64_t> failed_rounds;
        size_t round_tasks = 0;
        std::chrono::steady_clock::time_point round_started;
        State state = State::Waiting;
        std::optional<uint64_t> task_set;
        // Only this failed TaskSet may add facts until a newer consumer round
        // begins; late older-round facts cannot revoke replacement outputs.
        std::optional<uint64_t> fetch_failed_task_set;
        OptionalPreparation optional_preparation;
    };
    StageExecutionIdentity begin(uint32_t stage, const std::vector<uint32_t> &tasks);
    std::map<uint32_t, std::set<uint32_t>> replacement_tasks(const ExecutionPlan &plan,
        const std::vector<uint32_t> &stages) const;
    bool parents_ready(const Stage &stage) const;
    void invalidate_stage(uint32_t stage);
    std::set<uint32_t> required_stages() const;
    std::shared_ptr<const ExecutionPlanSnapshot> plan_snapshot_;
    const ExecutionPlan *plan_;
    StageOutputTracker &outputs_;
    AsyncLogFile history_;
    std::vector<uint32_t> order_;
    std::map<uint32_t, Stage> stages_;
    std::set<uint32_t> retired_stage_ids_;
    uint64_t graph_generation_ = 0;
    std::set<uint32_t> exchange_roots_;
    // Query-local fail-stop fence, distinct from successful completion (which
    // may still repair a lost final output before publication).
    bool aborted_ = false;
};
} // namespace lemo
