#pragma once
#include "cspark/plan/plan.hpp"
#include <map>

namespace cspark {
class ValidatedAdaptivePlan;
struct PartitionStatistics {
    uint64_t rows = 0;
    uint64_t stored_bytes = 0;
};
struct StageStatistics {
    std::string query_id;
    std::string plan_sha256;
    uint32_t stage_id = 0;
    std::vector<TaskIdentity> selected;
    std::map<std::pair<uint32_t,uint32_t>, PartitionStatistics> port_partitions = {};
};
// Pure validation and aggregation; no files, network, or executor access.
StageStatistics summarize_stage(const ExecutionPlan &plan, const std::string &query_id,
    const std::string &plan_sha256, uint32_t stage_id,
    const std::vector<ResultManifest> &selected, const ValidatedAdaptivePlan *validated = nullptr);
// Validate the full plan once within this invocation, then apply the same
// per-stage selection/layout/overflow checks to each explicitly supplied stage.
std::map<uint32_t, StageStatistics> summarize_stages(const ExecutionPlan &plan, const std::string &query_id,
    const std::string &plan_sha256, const std::map<uint32_t, std::vector<ResultManifest>> &selected);
std::string encode_stage_statistics(const StageStatistics &statistics);
} // namespace cspark
