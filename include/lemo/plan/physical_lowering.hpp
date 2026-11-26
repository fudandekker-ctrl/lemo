#pragma once
#include "lemo/plan/rdd.hpp"
#include <set>

namespace lemo::physical {
// Stable wire slots are positional; ValueId stays in the owning physical plan.
inline Schema physical_wire_schema(const Columns &columns) {
    Schema result;
    for (size_t i = 0; i < columns.size(); ++i)
        result.push_back({static_cast<uint32_t>(i + 1), "__physical_slot_" + std::to_string(i + 1),
            encode_duckdb_storage_type(columns[i].type), columns[i].nullable});
    validate_storage_schema(result);
    return result;
}
struct FragmentInput {
    uint32_t port = 0;
    OutputRef producer;
    Columns columns; // Consumer slots, addressed by target_ordinal.
    Schema schema; // Full producer file Schema, addressed by source_ordinal.
    SortKeys ordering; // Required at this materialized input, in producer slots.
    Columns source_columns;
    std::vector<SlotBinding> bindings;
};
struct PhysicalBroadcastPorts {
    uint32_t build_port = 0, probe_port = 0;
};
// One selected region per request in the first lowering implementation. This
// is an encoding request, never an invitation to choose a new physical plan.
enum class UnionFragmentPhase { BranchProjection, Concatenate, PartitionLocal };
struct FragmentRequest {
    bool hash_lineage = false;
    bool partition_pairs = false;
    PlanIdentity identity;
    SessionId session;
    PhysicalNodeKind kind;
    NodeDescription node;
    std::shared_ptr<const PhysicalNode> selected_node; // Owned, immutable compile-time Spec snapshot.
    std::vector<FragmentInput> inputs;
    std::optional<SourceId> source;
    std::optional<OrderSpec> synthetic_order;
    Schema output_schema;
    bool public_result = false; // Only the selected result boundary may widen nullable.
    bool require_inline_inputs = false; // Narrow composition must not become intermediate materialization.
    std::vector<SlotBinding> result_bindings; // Node output slots -> public output slots.
    std::vector<NativeHashKey> partition_keys; // physical input port / zero-based slot.
    std::optional<PhysicalBroadcastPorts> broadcast;
    std::optional<NativeTopNContract> topn;
    // Ports are physical input ports until the factory maps them to native ports.
    std::optional<NativeRangeContract> range;
    std::optional<NativeOffsetContract> offset;
    std::optional<NativeRankContract> rank;
    std::vector<AggregateStateSignature> aggregate_states;
    std::optional<GroupingSetsSpec> grouping_sets;
    // Compile-time expansion only. Concatenate reads normalized branch output,
    // while BranchProjection retains the original producer schema and slots.
    std::optional<UnionFragmentPhase> union_phase;
};
struct FragmentPortBinding { uint32_t physical_port = 0, native_port = 0; };
struct EncodedPhysicalFragment {
    NativeTaskFragment fragment;
    std::vector<FragmentPortBinding> ports;
    std::shared_ptr<const TaskComputationBase> checked = {};
};
using NativeFragmentFactory = std::function<EncodedPhysicalFragment(const FragmentRequest &)>;
// Compiler-only capability supplied by the native bridge. No engine objects,
// runtime state or Stage selection crosses this interface. The encoder owns its
// query-local session and preserves the original region's external bindings.
struct AdaptiveFragmentTemplate {
    std::optional<uint32_t> computation;
    std::vector<NativeHashKey> keys;
    bool ordinary_join = false;
    NativeFragmentFactory encode;
};
using AdaptiveFragmentInspector = std::function<std::optional<AdaptiveFragmentTemplate>(const std::shared_ptr<const TaskComputationBase> &)>;
struct ExchangeReuseField {
    PhysicalValueRef representative, requested;
};
struct ExchangeReuseCandidate {
    OutputRef requested, representative;
    std::vector<ExchangeReuseField> fields;
    OutputProperties properties;
};
struct ExchangeReuseAnalysis {
    PlanIdentity identity{PlanId(0),0};
    SessionId session{0};
    bool enabled = true;
    std::vector<ExchangeReuseCandidate> candidates;
    std::map<OutputRef,std::string> skipped;
};
// Borrowed compiler proof checker, consumed synchronously; never stored in a plan or Task.
using ExchangeReuseProofVerifier = std::function<bool(const PreparedPhysicalPlan &,
    const PartitionedPhysicalPlan &, const ExchangeReuseAnalysis &)>;
class PhysicalExchangeReusePlan {
public:
    const ExchangeReuseAnalysis &proof() const noexcept { return proof_; }
    const std::map<OutputRef,OutputRef> &references() const noexcept { return references_; }
private:
    friend PhysicalExchangeReusePlan select_physical_exchange_reuse(const PreparedPhysicalPlan &,
        const PartitionedPhysicalPlan &, const ExchangeReuseAnalysis &, const ExchangeReuseProofVerifier &);
    explicit PhysicalExchangeReusePlan(ExchangeReuseAnalysis proof) : proof_(std::move(proof)) {}
    ExchangeReuseAnalysis proof_;
    std::map<OutputRef,OutputRef> references_;
};
// Mandatory pure contract verification, independent of optional selection.
void validate_physical_exchange_reuse_analysis(const PreparedPhysicalPlan &,
    const PartitionedPhysicalPlan &, const ExchangeReuseAnalysis &, const ExchangeReuseProofVerifier &);
void validate_physical_exchange_reuse(const PreparedPhysicalPlan &, const PartitionedPhysicalPlan &,
    const PhysicalExchangeReusePlan &, const ExchangeReuseProofVerifier &);

struct PhysicalStageOutput {
    RddId rdd;
    uint32_t stage = 0, port = 0;
    PartitionReadKind read_kind = PartitionReadKind::Narrow;
    uint32_t exchange = 0;
    // Narrow RDD partitions retain immutable producer coordinates. Shared
    // Exchange destinations retain keys only; shared_maps names one map domain.
    std::map<uint32_t, std::vector<ProducerPartition>> partitions;
    // Shared Exchange producer domain. Destination keys remain logical RDD
    // partitions; their vectors are empty rather than M copied coordinates.
    struct SharedMaps { uint32_t count = 0, first = 0; };
    std::optional<SharedMaps> shared_maps;
};
struct PhysicalStageTrace {
    NodeId node;
    uint32_t stage = 0;
    std::vector<RegionRef> regions;
    std::vector<FragmentPortBinding> ports;
    std::optional<UnionFragmentPhase> union_phase;
    uint32_t computation = 0; // Pre-assembly identity inside the native region.
};
struct PhysicalStageLoweringOptions {
    bool adaptive_coalesce = true;
    std::optional<bool> describe_exchange_reuse;
};
// Compiler-only provenance of an external input after region fusion. The
// original computation partition/port and final Task port are different domains.
// Never encoded in Tasks or used as output/Attempt selection authority.
struct ComputationInputOrigin {
    uint32_t computation = 0, partition = 0, port = 0;
};
struct PhysicalTaskInputTrace {
    ComputationInputOrigin origin;
    uint32_t stage = 0, task = 0, port = 0;
    std::optional<uint32_t> read_group;
};
struct LoweringResult {
    PlanIdentity identity;
    SessionId session;
    ExecutionPlan execution;
    std::shared_ptr<const ExecutionPlanValidation> validation;
    ResultContract result;
    // Only materialized outputs have producer coordinates. An inline output is
    // consumed by the named Exchange writer inside the same map task.
    std::map<OutputRef, PhysicalStageOutput> outputs;
    std::map<OutputRef, NodeId> inline_outputs;
    std::vector<PhysicalStageTrace> traces;
    std::map<OutputRef,OutputRef> reused_exchanges;
    std::set<NodeId> pruned_nodes;
    std::vector<PhysicalTaskInputTrace> input_origins;
};
// Implemented in master/planning. Factory borrows the native session only for
// this call; returned plans/fragments own their bytes and contain no callbacks.
LoweringResult lower_physical_stages(const PreparedPhysicalPlan &,
    const PartitionedPhysicalPlan &, const NativeFragmentFactory &,
    const PhysicalStageLoweringOptions &options = {},
    const PhysicalExchangeReusePlan *reuse = nullptr, const ExchangeReuseProofVerifier &verify = {});
} // namespace lemo::physical
