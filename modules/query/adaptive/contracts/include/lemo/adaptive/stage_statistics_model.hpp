#pragma once
#include "lemo/plan/plan.hpp"
#include <map>

namespace lemo {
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
} // namespace lemo
