#pragma once

#include "cspark/plan/physical_types.hpp"
#include <functional>
#include <set>

namespace cspark::physical {
class PhysicalPlan;
// A scoped choice to consume derived facts, never a supplied distribution proof.
struct HashPartitioningReusePlan {
    PlanIdentity identity;
    SessionId session;
    // Outputs eligible for Exchange omission; never controls property derivation.
    std::set<OutputRef> retained_outputs;
    std::set<NodeId> consumers;
};
void validate_hash_partitioning_reuse(const PhysicalPlan &, const HashPartitioningReusePlan &);

// Only native-proven candidates cross this boundary. Window IDs are local to
// one synchronous call; the bridge retains their native node mapping.
struct WindowGroupLimitCandidate {
    uint64_t window = 0;
    uint32_t function = 0;
    uint64_t limit = 0;
};
using WindowGroupLimitSelector = std::function<std::vector<WindowGroupLimitCandidate>(
    const std::vector<WindowGroupLimitCandidate> &)>;
void validate_window_group_limit_selection(const std::vector<WindowGroupLimitCandidate> &candidates,
    const std::vector<WindowGroupLimitCandidate> &selected);
} // namespace cspark::physical
