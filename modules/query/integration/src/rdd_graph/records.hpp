#pragma once
#include "../native_rdd_execution_internal.hpp"
#include "lemo/cli/native_aqe_observer.hpp"
#include "lemo/cli/native_job_compilation.hpp"
#include "lemo/native_planning/aggregate_state_binding.hpp"
#include <map>
#include <unordered_map>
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
struct ComputationOutput {
    p::OutputRef ref;
    p::PhysicalOutput output;
    Schema schema;
    size_t computation;
    NativeRDDOutputLayout::Ptr layout;
};
struct ReadComputation { uint32_t computation, port, exchange; };
struct OrderFact { duckdb::LogicalType type; p::ComparisonSemantics comparison; };
struct ComputationDescription {
    p::compilation::PhysicalComputationPlan graph;
    // Keep original qualified column facts alive through final encoding and
    // attachment assembly, in their original relative destruction order.
    std::unordered_map<c::ExprId,p::HashContract,c::ExprIdHash> hash_columns;
    std::unordered_map<c::ExprId,OrderFact,c::ExprIdHash> order_columns;
    std::unordered_map<c::ExprId,NativeAggregateStateBinding::Ptr,c::ExprIdHash> state_columns;
    std::unordered_map<c::ExprId,c::ExprId,c::ExprIdHash> direct_aliases;
    std::map<p::NodeId,Encoding> encodings;
    std::vector<ComputationOutput> outputs;
    std::unordered_map<const NativeShuffledPlanningRDD *,uint32_t> exchanges;
    std::vector<NativeJobShuffleCapture> job_shuffles;
    std::vector<NativeJobBroadcastCapture> job_broadcasts;
    std::map<uint32_t,e::exchange::ShuffleOrigin> shuffle_origins;
    std::set<uint32_t> coalescible_exchanges;
    std::map<uint32_t,NativeShuffleQueryStageBinding> actual_shuffle_bindings;
    std::map<std::pair<size_t,uint32_t>,ReadComputation> read_computations;
};
InputAnalysis analyze_inputs(const e::PlanningBorrow<const NativeBatchPlanningRDD> &,
    const std::vector<NativeRDDPath> &);
ComputationDescription describe_computations(const e::PlanningBorrow<const NativeBatchPlanningRDD> &,
    const InputAnalysis &, p::PlanIdentity, p::SessionId, const std::optional<Schema> &);
// Borrow the original counters and records. The caller invokes these operations
// at the original sites in the single lineage traversal; no extra planning pass.
class ReadDomainBinder {
public:
    ReadDomainBinder(ComputationDescription &description, const InputAnalysis &analysis, uint32_t &next_exchange)
        : description_(description), analysis_(analysis), next_exchange_(next_exchange) {}
    uint32_t attach_exchange(const e::PlanningBorrow<const NativeShuffledPlanningRDD> &, size_t);
    void shuffle_read(size_t, uint32_t, p::compilation::ComputationPartition &, uint32_t,
        const e::PlanningBorrow<const NativeShuffledPlanningRDD> &, size_t, uint32_t);
private:
    ComputationDescription &description_;
    const InputAnalysis &analysis_;
    uint32_t &next_exchange_;
};
} // namespace lemo::native_rdd_execution_detail
