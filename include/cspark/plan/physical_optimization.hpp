#pragma once

#include "cspark/plan/physical_types.hpp"
#include <functional>
#include <set>

namespace cspark::physical {
class PhysicalPlan;
// Query-local native estimates, in postorder. Rows and projected column counts
// describe the existing bounded Join-order heuristic; they are not byte sizes.
struct JoinOrderOperation {
    bool keyed = false;
    long double left_rows = 0, right_rows = 0, output_rows = 0;
    size_t left_columns = 0, right_columns = 0, output_columns = 0;
};
using JoinOrderStatistics = std::vector<JoinOrderOperation>;
// Compiler evidence is deliberately separate from optional policy. A selected
// candidate never authorizes a different source, expression or comparison.
struct RuntimeFilterCandidate {
    NodeId join;
    OutputRef build;
    uint32_t build_column = 0;
    SourceId source;
    uint32_t source_column = 0;
    duckdb::LogicalType type;
    bool partition_only = false;
};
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
