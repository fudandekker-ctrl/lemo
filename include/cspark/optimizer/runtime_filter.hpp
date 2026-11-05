#pragma once

#include "cspark/plan/physical_plan.hpp"
#include <functional>

namespace cspark::physical {
struct RuntimeFilterOptions {
    bool enabled = false;
    uint64_t maximum_build_bytes = 1024 * 1024;
    uint32_t maximum_filters = 16;
};
// The native owner proves expression safety through each opaque local region.
// Policy code cannot inspect or reconstruct the engine's expression graph.
using RuntimeFilterPathProof = std::function<bool(const PhysicalNode &, ValueId)>;
std::vector<RuntimeFilterCandidate> select_runtime_filters(const PhysicalPlan &,
    const RuntimeFilterPathProof &, const RuntimeFilterOptions & = {});
} // namespace cspark::physical
