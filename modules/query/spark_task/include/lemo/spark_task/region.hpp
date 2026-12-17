#pragma once
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include <functional>
namespace duckdb { class Binder; }
namespace lemo {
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
    // The owning RDD may authenticate its frozen binding in this exact connection.
    // The returned support is still compared with the physical node below.
    std::function<execution::aggregate::HashAggregateSupport(duckdb::Connection &,
        const execution::aggregate::HashAggregateExec &)> qualify_hash_aggregate;
    duckdb::Binder *binder = nullptr; // Borrowed only for native mandatory subquery lowering.
    std::function<NativeAggregateDistinctInput(const execution::SparkPlan &)> distinct_inputs;
};
// Lower a closed prepared physical region. This only builds a native tree; it
// never creates Task boundaries, selects attempts, moves rows, or executes SQL.
// Unknown nodes, PlanLater, unmet requirements and missing input bindings fail.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_task_region(duckdb::Connection &,
    const execution::SparkPlan::Ptr &,const std::vector<NativeTaskInputBinding> &,NativeTaskRegionOptions);
} // namespace lemo
