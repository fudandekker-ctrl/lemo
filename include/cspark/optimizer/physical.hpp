#pragma once

#include "cspark/plan/physical_lowering.hpp"

// Distributed compile-time choices only. No native session, role service,
// runtime output state or mandatory preparation is owned by this module.
namespace cspark::physical {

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

// Output remains a draft: mandatory preparation and validation are independent.
DraftPhysicalPlan optimize_physical_plan(DraftPhysicalPlan, const PhysicalOptimizerOptions & = {});
DraftPhysicalPlan optimize_non_equi_joins(DraftPhysicalPlan, const PhysicalOptimizerOptions &);

// Decisions only: preparation re-derives and checks every retained fact.
HashPartitioningReusePlan select_hash_partitioning_reuse(const PhysicalPlan &, bool enabled = true);
std::vector<WindowGroupLimitCandidate> select_window_group_limits(
    const std::vector<WindowGroupLimitCandidate> &, bool enabled = true);

// Post-partition selection. Native equivalence is supplied by a synchronous
// borrowed verifier; the plan contract rechecks layout, fields and dependencies.
PhysicalExchangeReusePlan select_physical_exchange_reuse(const PreparedPhysicalPlan &,
    const PartitionedPhysicalPlan &, const ExchangeReuseAnalysis &, const ExchangeReuseProofVerifier &);

} // namespace cspark::physical
