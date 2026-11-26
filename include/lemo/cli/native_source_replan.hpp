#pragma once
#include "lemo/cli/native_rdd_execution.hpp"
#include "lemo/cli/native_source_aqe_observer.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/shuffle_partition_spec.hpp"
#include "lemo/master/native_job.hpp"

namespace lemo {
// Compile-only product owned by the external native revision driver. Explicit
// Roots retain source identity on its planning owner; no managed value enters
// an RDD core, Task, publication or native Job attachment.
//
// The normalized Task lowering contains original producer computations. It is
// NOT an executable revision: the next assembler must replace authenticated
// input cuts with the installed prefix and replay the exact source read specs.
// No dispatchable CompiledQuery or ResultAction is exposed here.
class NativeSourceReplanCompilation final {
public:
    struct Input {
        // Both identities are needed when one producer appears at different
        // source read positions/specs; Exchange identity alone is insufficient.
        execution::PlanningObjectIdentity node, normalized_node, stage, reader;
        int32_t source_stage_id, shuffle_id;
        uint32_t producer_stage, exchange_id, output_port, buckets;
        uint32_t lowered_producer_stage, lowered_exchange_id, lowered_output_port;
        execution::PartitionSpecs partition_specs;
    };
    static std::unique_ptr<NativeSourceReplanCompilation> compile(
        execution::PlanningOwnerAccess &, execution::QueryExecutionSession::Ptr,
        NativeSourceShuffleStageRegistry::Ptr, std::shared_ptr<const ExecutionPlanSnapshot> base,
        execution::SparkPlan::Ptr candidate, physical::PlanIdentity, physical::SessionId,
        const std::optional<Schema> &storage_output_schema = {});
    NativeSourceReplanCompilation(const NativeSourceReplanCompilation &) = delete;
    NativeSourceReplanCompilation &operator=(const NativeSourceReplanCompilation &) = delete;
    const std::shared_ptr<const ExecutionPlanSnapshot> &base() const { return base_; }
    const std::shared_ptr<const ExecutionPlanSnapshot> &provisional_definition() const { return definition_; }
    const std::vector<Input> &inputs() const { return inputs_; }
    const std::vector<NativeCompiledStage> &compiled_stages() const;
    execution::SparkPlan::Ptr candidate(execution::PlanningOwnerAccess &) const;
    execution::SparkPlan::Ptr task_plan(execution::PlanningOwnerAccess &) const;
    execution::PlanningRDD::Ptr rdd(execution::PlanningOwnerAccess &) const;
    std::vector<NativeShuffleQueryStageBinding> lowered_bindings(execution::PlanningOwnerAccess &) const;
    // Recheck after compilation or before constructing a provisional revision;
    // this does not replace the Coordinator's prepare/commit materialization fences.
    void validate_current_inputs(execution::PlanningOwnerAccess &) const;
private:
    struct Boundary {
        execution::PlanningRoot<const execution::SparkPlan> stage;
        execution::PlanningRoot<const execution::PlanningRDD> reader;
    };
    NativeSourceReplanCompilation(execution::PlanningOwnerAccess &, execution::QueryExecutionSession::Ptr,
        NativeSourceShuffleStageRegistry::Ptr, std::shared_ptr<const ExecutionPlanSnapshot>,
        execution::SparkPlan::Ptr, execution::SparkPlan::Ptr, execution::PlanningRDD::Ptr,
        NativeRDDExecution, std::vector<Input>, std::vector<Boundary>);
    const execution::PlanningDispatcher owner_;
    const execution::PlanningRoot<const execution::QueryExecutionSession> session_;
    const execution::PlanningRoot<const NativeSourceShuffleStageRegistry> registry_;
    const std::shared_ptr<const ExecutionPlanSnapshot> base_, definition_;
    const execution::PlanningRoot<const execution::SparkPlan> candidate_, task_plan_;
    const execution::PlanningRoot<const execution::PlanningRDD> rdd_;
    const NativeRDDExecution lowered_;
    const std::vector<Input> inputs_;
    const std::vector<Boundary> boundaries_;
};
} // namespace lemo
