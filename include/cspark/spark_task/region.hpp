#pragma once
#include "cspark/spark_task/aggregate.hpp"
#include "cspark/execution/aggregate/sort_aggregate_exec.hpp"
#include <functional>
namespace cspark {
// A boundary is selected by the Stage/Task owner, by physical object identity.
// Its provider builds a fresh native input occurrence (scan/shuffle input), not
// a fallback evaluator for unsupported operators. It must use this Task's index
// allocation domain and preserve the boundary's exact output layout/properties.
// Existing native binder indexes are admitted only after collision checking.
using NativeTaskIndexAllocator = std::function<duckdb::TableIndex()>;
struct NativeTaskInputBinding {
    execution::SparkPlan::Ptr boundary;
    std::function<duckdb::unique_ptr<duckdb::LogicalOperator>(duckdb::Connection &, const NativeTaskIndexAllocator &)> build;
};
struct NativeTaskRegionOptions {
    NativeTaskIndexAllocator allocate_index;
    std::function<NativeAggregateDistinctInput(const execution::SparkPlan &)> distinct_inputs;
};
// Lower a closed prepared physical region. This only builds a native tree; it
// never creates Task boundaries, selects attempts, moves rows, or executes SQL.
// Unknown nodes, PlanLater, unmet requirements and missing input bindings fail.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_task_region(duckdb::Connection &,
    const execution::SparkPlan::Ptr &,const std::vector<NativeTaskInputBinding> &,NativeTaskRegionOptions);
} // namespace cspark
