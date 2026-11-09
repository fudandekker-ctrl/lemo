#pragma once

#include "cspark/plan/physical_lowering.hpp"

namespace cspark::physical::compilation {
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
    std::map<OutputRef, OutputRef> reused_exchanges;
    std::set<NodeId> pruned_nodes;
};
class CompiledExecutionPlan;
// Selected independently of encoding. No callbacks or DuckDB objects are held.
class ExecutionRegionPlan {
public:
    ExecutionRegionPlan(const ExecutionRegionPlan &) = delete;
    ExecutionRegionPlan &operator=(const ExecutionRegionPlan &) = delete;
    ExecutionRegionPlan(ExecutionRegionPlan &&) noexcept = default;
    ExecutionRegionPlan &operator=(ExecutionRegionPlan &&) noexcept = default;
    uint32_t owner(uint32_t computation) const { return owners_.at(computation); }
    const std::map<uint32_t, std::set<uint32_t>> &groups() const { return groups_; }
private:
    friend ExecutionRegionPlan plan_execution_regions(PhysicalComputationPlan, const PreparedPhysicalPlan &);
    friend CompiledExecutionPlan compile_execution_regions(ExecutionRegionPlan, const NativeFragmentFactory &);
    explicit ExecutionRegionPlan(PhysicalComputationPlan plan) : computations_(std::move(plan)) {}
    PhysicalComputationPlan computations_;
    std::map<uint32_t, uint32_t> owners_;
    std::map<uint32_t, std::set<uint32_t>> groups_;
};
struct CompiledPartition : ComputationPartition {
    uint32_t native_variant = 0;
};
// Query-local construction graph. Leaf encodings are retained by checked bases;
// only final graphs become protocol regions.
struct RegionNodeDefinition {
    uint32_t identity = 0;
    std::shared_ptr<const TaskComputationBase> computation;
    std::vector<NativeExecutionRegionInput> inputs;
    bool shared = false;
};
struct RegionDefinition {
    std::vector<RegionNodeDefinition> nodes;
    std::vector<NativeRegionOutput> outputs;
};
struct CompiledRegion {
    uint32_t id = 0;
    NativeTaskFragment fragment;
    std::vector<NativeTaskFragment> variants;
    std::vector<std::shared_ptr<const RegionDefinition>> definitions;
    std::vector<CompiledPartition> partitions;
    std::vector<PlanExchange> exchanges;
    std::optional<TableOutput> table_output;
    std::vector<std::shared_ptr<const TaskComputationBase>> checked_computations;
};
// Native compilation owns templates and bindings, never dispatchable Tasks.
class CompiledExecutionPlan {
public:
    CompiledExecutionPlan(const CompiledExecutionPlan &) = delete;
    CompiledExecutionPlan &operator=(const CompiledExecutionPlan &) = delete;
    CompiledExecutionPlan(CompiledExecutionPlan &&) noexcept = default;
    CompiledExecutionPlan &operator=(CompiledExecutionPlan &&) noexcept = default;
private:
    friend CompiledExecutionPlan compile_execution_regions(ExecutionRegionPlan, const NativeFragmentFactory &);
    friend LoweringResult expand_execution_tasks(CompiledExecutionPlan);
    CompiledExecutionPlan(LoweringResult metadata, std::vector<CompiledRegion> regions)
        : metadata_(std::move(metadata)), regions_(std::move(regions)) {}
    LoweringResult metadata_;
    std::vector<CompiledRegion> regions_;
};
FragmentRequest make_fragment_request(const PreparedPhysicalPlan &, const PhysicalNode &);
void bind_public_result(const PreparedPhysicalPlan &, FragmentRequest &, OutputRef);
EncodedPhysicalFragment compile_fragment(const FragmentRequest &, const NativeFragmentFactory &);
ExecutionRegionPlan plan_execution_regions(PhysicalComputationPlan, const PreparedPhysicalPlan &);
CompiledExecutionPlan compile_execution_regions(ExecutionRegionPlan, const NativeFragmentFactory &);
LoweringResult expand_execution_tasks(CompiledExecutionPlan);
} // namespace cspark::physical::compilation
