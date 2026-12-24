#pragma once
#include "encoding_records.hpp"
#include "column_facts.hpp"
#include "lemo/cli/native_aqe_observer.hpp"
#include "lemo/cli/native_job_compilation.hpp"
#include "lemo/compilation/execution_regions.hpp"
#include <map>
#include <set>
#include <unordered_map>
namespace lemo::native_rdd_execution_detail {
struct InputAnalysis;
struct ComputationOutput {
    p::OutputRef ref;
    p::PhysicalOutput output;
    StorageSchema schema;
    size_t computation;
    NativeRDDOutputLayout::Ptr layout;
};
struct ReadComputation { uint32_t computation, port, exchange; };
struct ComputationDescription {
    p::compilation::PhysicalComputationPlan graph;
    // Keep facts through final encoding/attachment, before the original records.
    ColumnFacts column_facts;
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
ComputationDescription describe_computations(const e::PlanningBorrow<const NativeBatchPlanningRDD> &,
    const InputAnalysis &, p::PlanIdentity, p::SessionId, const std::optional<StorageSchema> &, bool private_wide_integer_result);
} // namespace lemo::native_rdd_execution_detail
