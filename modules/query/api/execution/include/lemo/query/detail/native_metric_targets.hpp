#pragma once
#include "lemo/query/native_job.hpp"
#include <utility>

namespace lemo::native_job_detail {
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
