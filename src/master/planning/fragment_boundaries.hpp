#pragma once
#include "cspark/master/planning.hpp"

namespace cspark::planning_detail {
// Compilation-local coordinates captured before Stage fusion discards RDD roots.
// This is not serialized, and does not identify an effective runtime output.
struct FragmentBoundary {
    uint32_t rdd = 0, stage = 0, task = 0, node = 0;
    // Requested and canonical Exchange IDs for a positional read alias.
    std::optional<std::pair<uint32_t,uint32_t>> reused_exchange = {};
};
struct FragmentCompilation {
    ExecutionPlan plan;
    std::vector<FragmentBoundary> boundaries;
};
FragmentCompilation compile_rdd_boundaries(const RDDGraph &graph);
} // namespace cspark::planning_detail
