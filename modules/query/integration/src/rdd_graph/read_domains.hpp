#pragma once
#include "lemo/execution/planning_heap.hpp"
#include <cstddef>
#include <cstdint>
namespace lemo { class NativeShuffledPlanningRDD; }
namespace lemo::physical::compilation { struct ComputationPartition; }
namespace lemo::native_rdd_execution_detail {
namespace p = physical;
namespace e = execution;
struct InputAnalysis;
struct ComputationDescription;
// Borrow the original counters and records. The caller invokes these operations
// at the original sites in the single lineage traversal; no extra planning pass.
// Local to one consumer port and owner frame; indices survive graph growth.
struct ShuffleReadBinding {
    e::PlanningBorrow<const NativeShuffledPlanningRDD> reader;
    size_t parent;
    uint32_t exchange;
};
class ReadDomainBinder {
public:
    ReadDomainBinder(ComputationDescription &description, const InputAnalysis &analysis, uint32_t &next_exchange)
        : description_(description), analysis_(analysis), next_exchange_(next_exchange) {}
    ShuffleReadBinding bind_shuffle_read(const e::PlanningBorrow<const NativeShuffledPlanningRDD> &, size_t);
    void shuffle_read(size_t, uint32_t, p::compilation::ComputationPartition &, uint32_t,
        const ShuffleReadBinding &, uint32_t);
private:
    uint32_t attach_exchange(const e::PlanningBorrow<const NativeShuffledPlanningRDD> &, size_t);
    ComputationDescription &description_;
    const InputAnalysis &analysis_;
    uint32_t &next_exchange_;
};
} // namespace lemo::native_rdd_execution_detail
