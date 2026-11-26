#pragma once
#include "lemo/execution/planning_heap.hpp"
#include "lemo/execution/planning_rdd.hpp"
#include "lemo/master/compiled_query.hpp"
#include "lemo/plan/physical_types.hpp"
#include "lemo/catalyst/plans/query_plan.hpp"
#include "lemo/rdd/rdd.hpp"
namespace duckdb { class DataChunk; }
namespace lemo {
struct NativeRDDExecution;
struct NativeShuffleQueryStageBinding;
struct NativeJobCaptures;
class NativeShuffledPlanningRDD;
// Non-retaining association minted by actual lowering. It proves which live
// physical plan produced this validated EP, without rooting that graph in the
// sealed artifact or creating another planning/selection authority.
class NativeResultPlanBinding final {
public:
    NativeResultPlanBinding() = default;
    bool matches(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const execution::SparkPlan>, const CompiledQuery &) const;
    NativeShuffleQueryStageBinding source_shuffle(execution::PlanningOwnerAccess &,
        execution::PlanningBorrow<const NativeShuffledPlanningRDD>, const CompiledQuery &) const;
private:
    struct ShuffleBinding {
        execution::PlanningObjectIdentity reader, exchange;
        int32_t shuffle;
        uint32_t id, producer, port, buckets;
    };
    std::vector<ShuffleBinding> shuffles_;
    friend NativeRDDExecution lower_native_rdd_execution(execution::PlanningRDD::Ptr,
        physical::PlanIdentity, physical::SessionId, const std::optional<Schema> &, execution::PlanningDispatcher, NativeJobCaptures *);
    NativeResultPlanBinding(execution::PlanningObjectIdentity plan, std::shared_ptr<const ExecutionPlanValidation> validation)
        : plan_(std::move(plan)), validation_(std::move(validation)) {}
    execution::PlanningObjectIdentity plan_;
    std::shared_ptr<const ExecutionPlanValidation> validation_;
};
// Compiler/frontend metadata only. Storage Schema keeps unique slot labels;
// public names, ExprIds and repeated ordinals remain independent of that wire.
struct NativeRDDExecution {
    CompiledQuery query;
    physical::ResultContract result;
    catalyst::PlanSchema public_schema;
    std::vector<catalyst::ExprId> output_expr_ids;
    NativeResultPlanBinding result_plan;
};
// Consume the owner-local SQLPlanningRDD and its native planning views; export
// the same sealed SQLExecutionRDD core for the existing Job attachment.
// Identity arguments belong to this compilation, never derived by casting RDD
// or expression IDs. The caller retains/attaches the existing query read scope;
// this function neither resolves latest nor acquires a new pin or Task lease.
NativeRDDExecution lower_native_rdd_execution(execution::PlanningRDD::Ptr,
    physical::PlanIdentity, physical::SessionId, const std::optional<Schema> &storage_output_schema = {},
    execution::PlanningDispatcher planning_owner = {}, NativeJobCaptures *action_captures = nullptr);
} // namespace lemo
