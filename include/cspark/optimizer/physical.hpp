#pragma once

#include "cspark/plan/physical_lowering.hpp"
#include "cspark/plan/native_query.hpp"

// Distributed compile-time choices only. No native session, role service,
// runtime output state or mandatory preparation is owned by this module.
namespace cspark::physical {

struct JoinOrderCost {
    long double pairs = 0;
    long double shuffle_values = 0;
    size_t keyed = 0, unkeyed = 0;
};
JoinOrderCost estimate_join_order_cost(const JoinOrderStatistics &, uint32_t buckets, JoinStrategy);
bool join_order_candidate_improves(const JoinOrderCost &current, const JoinOrderCost &candidate);
std::optional<NativeQuery> equality_join_order_candidate(const NativeQuery &);

enum class JoinSelectionPolicy { Auto, Shuffle, BroadcastRight };
struct PhysicalOptimizerOptions {
    bool auto_broadcast = true;
    int64_t auto_broadcast_threshold_bytes = 10 * 1024 * 1024;
    uint64_t non_equi_broadcast_max_rows = 10000;
    JoinSelectionPolicy join_policy = JoinSelectionPolicy::Auto;
};
struct BroadcastSelectionInput {
    JoinType type = JoinType::Inner;
    bool hash_keys_supported = false;
    std::array<uint32_t, 2> ports{{0, 1}};
    std::array<std::optional<uint64_t>, 2> bytes;
};
// Spark v4.0.1 JoinSelectionHelper; preserves explicit policy and unknown sizes.
BroadcastSelection select_broadcast_join(const BroadcastSelectionInput &,
                                         const PhysicalOptimizerOptions & = {});
BroadcastSelection select_equi_join(const NodeDescription &, const JoinSpec &,
                                    const JoinInputEstimates &, const PhysicalOptimizerOptions &);
BroadcastSelection select_non_equi_join(const NodeDescription &, JoinType,
    const JoinInputEstimates &, const PhysicalOptimizerOptions &);

// Report construction-time choices without changing the selected nodes or estimates.
void log_physical_join_choices(const PhysicalPlan &, const PhysicalOptimizerOptions &);

// Decisions only: preparation re-derives and checks every retained fact.
HashPartitioningReusePlan select_hash_partitioning_reuse(const PhysicalPlan &, bool enabled = true);
std::vector<WindowGroupLimitCandidate> select_window_group_limits(
    const std::vector<WindowGroupLimitCandidate> &, bool enabled = true);

// Post-partition selection. Native equivalence is supplied by a synchronous
// borrowed verifier; the plan contract rechecks layout, fields and dependencies.
PhysicalExchangeReusePlan select_physical_exchange_reuse(const PreparedPhysicalPlan &,
    const PartitionedPhysicalPlan &, const ExchangeReuseAnalysis &, const ExchangeReuseProofVerifier &);

} // namespace cspark::physical
