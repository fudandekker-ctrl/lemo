#pragma once
#include "cspark/master/task_scheduler.hpp"
#include "cspark/master/stage_execution.hpp"
#include "cspark/master/stage_outputs.hpp"
#include <set>

namespace cspark {
// Spark DAGScheduler subset. Owns stage decisions; output tracker supplies facts
// and lifecycle guard reserves/checks query-local rounds on the serialized event pump.
class DAGScheduler {
public:
    struct Callbacks {
        std::function<RemoteTask(const PlanStage &, const PlanTask &)> make_task;
        // Optional observer; output/scheduler owners perform invalidation.
        std::function<void(const TaskIdentity &, const std::string &)> invalidated;
        std::function<void(uint32_t)> completed;
        std::function<std::vector<uint32_t>(const SchedulingWorker &)> worker_lost;
        std::function<void(uint32_t)> prepare;
    };
    DAGScheduler(const ExecutionPlan &plan, StageOutputTracker &outputs, StageExecutionState &lifecycle);
    // Event-loop entry points: submit ready work, then consume one delivered
    // batch. Neither waits nor polls the backend. The caller serializes them.
    bool finished() const;
    void submit_ready(TaskSchedulerQuery &scheduler, const Callbacks &callbacks);
    void handle_events(TaskSchedulerQuery &scheduler, const Callbacks &callbacks,
        const std::vector<TaskSetEvent> &events, const std::vector<SchedulingWorker> &losses);
    // Coordinator driver for initial execution and output-loss repair, using
    // the same submit/consume transitions and query-owned event mailbox.
    void run(TaskSchedulerQuery &scheduler, const Callbacks &callbacks);
    bool output_lost(const TaskIdentity &identity, TaskSchedulerQuery &scheduler,
                     const Callbacks &callbacks, const std::string &detail);
private:
    struct Submission { StageExecutionIdentity execution; uint64_t task_set; };
    enum class State { Waiting, Running, Completed };
    struct Stage {
        std::set<uint32_t> parents;
        State state = State::Waiting;
        std::optional<Submission> current;
    };
    bool parents_ready(const Stage &stage) const;
    void invalidate_stage(uint32_t stage);
    std::set<uint32_t> required_stages() const;
    const ExecutionPlan &plan_;
    StageOutputTracker &outputs_;
    StageExecutionState &lifecycle_;
    std::vector<uint32_t> order_;
    std::map<uint32_t, Stage> stages_;
};
} // namespace cspark
