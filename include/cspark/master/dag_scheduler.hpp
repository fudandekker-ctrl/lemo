#pragma once
#include "cspark/master/task_scheduler.hpp"
#include "cspark/plan/plan.hpp"
#include <set>

namespace cspark {
// Spark DAGScheduler submitStage / submitWaitingChildStages normal-path subset.
// Stage dependencies remain immutable; a completion is delivered only after
// coordinator-owned output validation/publication. No Worker/Attempt placement.
class DAGScheduler {
public:
    explicit DAGScheduler(const ExecutionPlan &plan);
    using Submit = std::function<uint64_t(uint32_t)>;
    using Publish = std::function<void(uint32_t, const std::vector<ResultManifest> &)>;
    void run(TaskSchedulerImpl &scheduler, const Submit &submit, const Publish &publish);
private:
    enum class State { Waiting, Running, Completed };
    struct Stage { std::set<uint32_t> parents; State state = State::Waiting; };
    std::vector<uint32_t> order_;
    std::map<uint32_t, Stage> stages_;
};
} // namespace cspark
