#include "lemo/adaptive/native_planning.hpp"

namespace lemo {
std::optional<AdaptiveResultPlan> select_adaptive_plan(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization *right, AdaptiveOptimizationOptions options,
    AdaptiveDecisionDiagnostic *diagnostic, const ValidatedAdaptivePlan *validated,
    const AdaptiveShuffleStatistics *statistics) {
    AdaptiveDecisionDiagnostic local; auto &trace = diagnostic ? *diagnostic : local;
    trace.stage = stage; trace.paired = right; trace.coalesce_reason.clear();
    trace.coalesce = options.coalesce ? AdaptiveCandidateResult::NotReached : AdaptiveCandidateResult::Disabled;
    if (!options.coalesce) return {};
    auto decision = coalesce_shuffle_reads(plan, stage, left, right, options.target_bytes,
        &trace.coalesce_reason,validated,options.coalesce_parallelism,options.coalesce_min_bytes,statistics);
    trace.coalesce = decision ? AdaptiveCandidateResult::Selected : AdaptiveCandidateResult::NoCandidate;
    if(trace.coalesce_reason.empty())
        trace.coalesce_reason=decision?"candidate":"no-compatible-reduction";
    return decision;
}
} // namespace lemo
