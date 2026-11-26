#pragma once
#include "lemo/native_planning/fragment_compilation.hpp"
#include <duckdb/planner/expression/bound_function_expression.hpp>
namespace lemo {
void register_native_offset_functions(duckdb::Connection &);
void set_native_task_partition(duckdb::Connection &, uint32_t);
void bind_native_task_partition(duckdb::LogicalOperator &, uint32_t);
bool native_task_partition_identity(const duckdb::BoundFunctionExpression &);
NativeLogicalPlan native_offset_plan(duckdb::Connection &, const NativeOffsetContract &,
    const std::vector<NativeFragmentSource> &);
}
