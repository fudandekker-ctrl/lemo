#pragma once
#include "cspark/master/task_scheduler.hpp"
#include "cspark/plan/plan.hpp"
#include <set>

namespace cspark {
// Spark DAGScheduler subset: submitStage, completion and FetchFailed handling.
// Output tracking stays behind callbacks; all state transitions run on the
// coordinator's serialized pump, using the durable Stage Attempt identity.
class DAGScheduler {
public:
    struct Submission { StageExecutionIdentity execution; uint64_t task_set; };
    struct Callbacks {
        std::function<Submission(uint32_t)> submit;
        // Store selected partitions; report complete only when every required
        // partition and parent is available. Partial repair remains Waiting.
        std::function<bool(StageExecutionIdentity, const std::vector<ResultManifest> &, bool)> publish;
        std::function<void(StageExecutionIdentity, const std::vector<ResultManifest> &, const std::string &)> failed;
        // Invalidate only the exact input Attempt still selected; nullopt means
        // a stale fetch has already been repaired. External input loss throws.
        std::function<std::optional<uint32_t>(const RemoteTask &, uint32_t)> input_lost;
        // Batch-revoke only outputs owned by this exact membership generation.
        std::function<std::vector<uint32_t>(const SchedulingWorker &)> worker_lost;
    };
    explicit DAGScheduler(const ExecutionPlan &plan);
    void run(TaskSchedulerImpl &scheduler, const Callbacks &callbacks);
    void invalidate_stage(uint32_t stage);
private:
    enum class State { Waiting, Running, Completed };
    struct Stage {
        std::set<uint32_t> parents;
        State state = State::Waiting;
        std::optional<Submission> current;
    };
    bool parents_ready(const Stage &stage) const;
    uint32_t result_stage_;
    std::set<uint32_t> required_stages() const;
    std::vector<uint32_t> order_;
    std::map<uint32_t, Stage> stages_;
};
} // namespace cspark
