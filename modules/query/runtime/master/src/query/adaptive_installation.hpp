#pragma once
#include "lemo/plan/plan.hpp"
#include <set>

namespace lemo::detail {
using StageTaskBases = std::map<std::pair<uint32_t, uint32_t>, std::shared_ptr<const StageTaskBase>>;

// The candidate snapshot has already checked exact fragment and table-action
// reuse. Every Task still needs its own binding and Worker capability check.
template <class Lookup, class Supports>
bool admit_adaptive_stage(const PlanStage &stage, const std::string &query, StageTaskBases &bases,
                          Lookup &&lookup, Supports &&supports) {
    std::set<uint32_t> admitted_variants;
    for (const auto &task : stage.tasks) {
        auto &base = bases[{stage.id, task.native_variant}];
        if (admitted_variants.insert(task.native_variant).second)
            base = lookup(stage.id, task.native_variant);
        const auto spec = base->bind(task, {query, stage.id, task.id, 0}, "/network/output");
        if (!supports(spec)) return false;
    }
    return true;
}

// Preserve the existing ownership order: the DAG prepares its replacement
// before invoking output/Job installation, then the caller adopts its current
// plan. Exceptions escape to the existing prepare/abandon fence. This helper
// owns no state and supplies neither rollback nor an injection/observer API.
template <class Outputs, class Job, class Dag, class Current>
void install_adaptive_objects(Outputs &&outputs, Job &&job, Dag &&dag, Current &&current) {
    dag([&] {
        outputs();
        job();
    });
    current();
}
} // namespace lemo::detail
