#pragma once
#include <duckdb/function/scalar_function.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>

namespace cspark {
// Role-free, stateless task-local adaptation of the legacy min/max router.
// Fresh receivers register this exact factory before native deserialization.
bool native_range_type(const duckdb::LogicalType &type);
duckdb::ScalarFunction native_range_bucket_function(const duckdb::LogicalType &type);
void register_native_range_bucket(duckdb::Connection &,const duckdb::LogicalType &);
bool native_range_bucket_identity(const duckdb::BoundFunctionExpression &);
} // namespace cspark
