#pragma once

#include "lemo/plan/physical_lowering.hpp"

namespace lemo::physical::compilation {
// Compiler partition bindings, not dispatchable Tasks. Ports are physical until
// the native compiler returns and verifies its explicit port assignment.
struct ComputationPartition {
    uint32_t id = 0;
    std::vector<PlanInput> inputs;
    std::vector<PlanInputPort> input_ports;
    std::vector<TaskOutputPort> output_ports;
    std::optional<uint32_t> partition_id;
};
struct PhysicalComputation {
    uint32_t id = 0;
    FragmentRequest request;
    std::vector<ComputationPartition> partitions;
    std::vector<PlanExchange> exchanges;
    std::optional<TableOutput> table_output;
    // Frozen writer action on this computation's complete result. Apply after
    // narrow region fusion; it is not a node inside the local computation.
    std::optional<NativeRangeMapSpec> range_map;
};
struct ComputationPlanHeader {
    std::vector<SourceSnapshot> snapshots;
    std::string strategy_reason;
    uint32_t partition_count = 1;
    PartitionRule partition_rule = PartitionRule::DuckDBHash;
    uint32_t result_stage = 0, result_port = 0;
};
struct PhysicalComputationPlan {
    PlanIdentity identity;
    SessionId session;
    ComputationPlanHeader execution;
    ResultContract result;
    std::vector<PhysicalComputation> computations;
    std::map<OutputRef, PhysicalStageOutput> outputs;
    std::map<OutputRef, NodeId> inline_outputs;
    std::vector<PhysicalStageTrace> traces;
    // Query-local roots lowered both for preparation and later consumers.
    // This selects numbering only. It grants no authority to adopt outputs.
    std::set<uint32_t> prepared_exchange_roots;
};
// Query-owned immutable facts consumed by region selection. These are not
// planning policies, callbacks, dispatch state or an alternative plan owner.
struct ExecutionRegionProofs {
    PlanIdentity identity;
    SessionId session;
    std::vector<NativeEvaluationDependency> native_evaluation_dependencies;
    std::set<NodeId> shared_boundaries;
};
// Assemble already selected computations and explicit partition dependencies.
// The factory is borrowed synchronously; the returned plan owns its checked
// fragments and final validation. No physical strategies are selected here.
// Callers must not mutate the execution contract while retaining validation.
LoweringResult lower_execution_regions(PhysicalComputationPlan,
    const ExecutionRegionProofs &, const NativeFragmentFactory &);
} // namespace lemo::physical::compilation
