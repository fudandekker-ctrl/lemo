#pragma once

#include "cspark/plan/physical_plan.hpp"
#include <functional>

namespace cspark::physical {
struct RuntimeFilterOptions {
    bool enabled = false;
    uint64_t maximum_build_bytes = 1024 * 1024;
    uint32_t maximum_filters = 16;
    // An already selected broadcast can become small after an upstream hop.
    // This is a planning decoded-size bound, separate from the unchanged
    // runtime 1MiB complete-domain transfer budget.
    uint64_t maximum_bridge_bytes = 8 * 1024 * 1024;
    // Native owner reports an effective business predicate, not expression
    // structure. Missing evidence conservatively disables candidate admission.
    std::function<bool(const PhysicalNode &)> build_has_filter;
    std::function<bool(const FixedSource &, uint32_t)> partition_target;
};
// The native owner proves expression safety through each opaque local region.
// Policy code cannot inspect or reconstruct the engine's expression graph.
using RuntimeFilterPathProof = std::function<bool(const PhysicalNode &, ValueId)>;
std::vector<RuntimeFilterCandidate> select_runtime_filters(const PhysicalPlan &,
    const RuntimeFilterPathProof &, const RuntimeFilterOptions & = {});
} // namespace cspark::physical
