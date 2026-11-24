#pragma once
#include "cspark/execution/planning_heap.hpp"
#include "cspark/execution/planning_rdd.hpp"
#include "cspark/master/compiled_query.hpp"
#include "cspark/plan/physical_types.hpp"
#include "cspark/catalyst/plans/query_plan.hpp"
#include "cspark/rdd/rdd.hpp"
namespace duckdb { class DataChunk; }
namespace cspark {
// Compiler/frontend metadata only. Storage Schema keeps unique slot labels;
// public names, ExprIds and repeated ordinals remain independent of that wire.
struct NativeRDDExecution {
    CompiledQuery query;
    physical::ResultContract result;
    catalyst::PlanSchema public_schema;
    std::vector<catalyst::ExprId> output_expr_ids;
};
// Consume the owner-local SQLPlanningRDD and its native planning views; export
// the same sealed SQLExecutionRDD core for the existing Job attachment.
// Identity arguments belong to this compilation, never derived by casting RDD
// or expression IDs. The caller retains/attaches the existing query read scope;
// this function neither resolves latest nor acquires a new pin or Task lease.
NativeRDDExecution lower_native_rdd_execution(execution::PlanningRDD::Ptr,
    physical::PlanIdentity, physical::SessionId, const std::optional<Schema> &storage_output_schema = {},
    execution::PlanningDispatcher planning_owner = {});
} // namespace cspark
