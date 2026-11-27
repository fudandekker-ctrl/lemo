#pragma once
#include "lemo/adaptive/materialization.hpp"
#include "lemo/adaptive/validated_plan.hpp"

namespace lemo {
// Pure validation and aggregation; no files, network, or executor access.
StageStatistics summarize_stage(const ExecutionPlan &plan, const std::string &query_id,
    const std::string &plan_sha256, uint32_t stage_id,
    const std::vector<ResultManifest> &selected, const ValidatedAdaptivePlan *validated = nullptr);
// Validate the full plan once within this invocation, then apply the same
// per-stage selection/layout/overflow checks to each explicitly supplied stage.
std::map<uint32_t, StageStatistics> summarize_stages(const ExecutionPlan &plan, const std::string &query_id,
    const std::string &plan_sha256, const std::map<uint32_t, std::vector<ResultManifest>> &selected);
std::string encode_stage_statistics(const StageStatistics &statistics);
// Recheck complete compact or dense selected layouts and statistics for AQE.
StageStatistics summarize_materialized_stage(const ExecutionPlan &, const Materialization &,
    const ValidatedAdaptivePlan *validated = nullptr);
// Only the existing cache owner can use its admitted immutable definition fast path.
// This is not a caller-supplied "already validated" switch.
class MaterializationStatistics {
    friend class MaterializationState;
    static StageStatistics summarize_selected(const ExecutionPlanSnapshot &, const std::string &query,
        const std::string &digest, uint32_t stage, const MaterializedBlocks &);
};
} // namespace lemo
