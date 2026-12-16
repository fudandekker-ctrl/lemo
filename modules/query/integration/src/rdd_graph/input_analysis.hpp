#pragma once
#include "region_records.hpp"
#include "lemo/compilation/adaptive_plan.hpp"
#include <unordered_set>
namespace lemo::native_rdd_execution_detail {
struct InputAnalysis {
    e::PlanningBorrow<const NativeBatchPlanningRDD> root;
    AdaptiveShuffleReadPolicy read_policy;
    e::PlanningBorrow<const NativeShuffledPlanningRDD> eligible_shuffle;
    std::vector<Region> lineage;
    std::vector<RequestedRead> requested_reads;
    std::unordered_set<const NativeBatchPlanningRDD *> keyed_sort_inputs, keyed_readers, keyed_finals, keyed_outputs;
};
InputAnalysis analyze_inputs(const e::PlanningBorrow<const NativeBatchPlanningRDD> &,
    const std::vector<NativeRDDPath> &, bool capture_occurrences);
} // namespace lemo::native_rdd_execution_detail
