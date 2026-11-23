#pragma once
#include "cspark/execution/spark_plan.hpp"
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/logical_operator.hpp>
namespace duckdb { class Connection; }
namespace cspark {
struct NativeTaskSource;
// Metadata-only Task input binding shared by genuine Scan and Shuffle boundaries.
// Caller verifies the boundary role. No row loop, file discovery or IO occurs.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_boundary_input(
    duckdb::Connection &, const execution::SparkPlan::Attributes &, const NativeTaskSource &,
    duckdb::Binder &task_index_owner, const std::vector<uint32_t> &output_to_source_column = {});
}
