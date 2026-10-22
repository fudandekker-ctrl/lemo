#pragma once
#include "cspark/plan/plan.hpp"
#include <map>

namespace cspark {
struct PartitionStatistics {
    uint64_t rows = 0;
    uint64_t stored_bytes = 0;
};
struct StageStatistics {
    std::string query_id;
    std::string plan_sha256;
    uint32_t stage_id = 0;
    std::vector<TaskIdentity> selected;
    std::map<uint32_t, PartitionStatistics> partitions;
    std::map<std::pair<uint32_t,uint32_t>, PartitionStatistics> port_partitions = {};
};
// Pure validation and aggregation; no files, network, or executor access.
StageStatistics summarize_stage(const ExecutionPlan &plan, const std::string &query_id,
    const std::string &plan_sha256, uint32_t stage_id,
    const std::vector<ResultManifest> &selected);
std::string encode_stage_statistics(const StageStatistics &statistics);
} // namespace cspark
