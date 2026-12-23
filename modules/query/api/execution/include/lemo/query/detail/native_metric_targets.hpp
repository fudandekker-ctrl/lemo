#pragma once
#include "lemo/query/native_job.hpp"
#include <utility>

namespace lemo::native_job_detail {
// A validated snapshot owns the checked bases, including variants that
// are not the Stage template. Ignore any stale hints on the input plan.
inline bool stage_has_metrics(const ExecutionPlanSnapshot &snapshot, const PlanStage &stage) {
    if (stage.native_fragment && !snapshot.task_base(stage.id, 0)->computation()->metrics().empty()) return true;
    for (uint32_t variant = 1; variant <= stage.native_variants.size(); ++variant)
        if (!snapshot.task_base(stage.id, variant)->computation()->metrics().empty()) return true;
    return false;
}

// Replanning adds accumulator owners, never a second completion ledger. Share
// factory nodes so copying a compilation does not clone its history of targets.
inline void retain_metric_targets(NativeJobCompilation &job, const NativeJobCompilation &additional) {
    using Factory = decltype(job.make_metrics_completion);
    using Preparation = NativeJobCompilation::MetricsPreparation;
    const auto original = std::make_shared<const Factory>(job.make_metrics_completion);
    const auto targets = std::make_shared<const Factory>(additional.make_metrics_completion);
    job.make_metrics_completion = [original, targets]() -> Preparation {
        auto prepare = (*original)();
        if (!prepare) return {};
        return [prepare = std::move(prepare), targets](const TaskSpec &task, const ResultManifest &result, bool result_task) {
            (void)targets; // A preparation may outlive the compilation that made it.
            return prepare(task, result, result_task);
        };
    };
}
} // namespace lemo::native_job_detail
