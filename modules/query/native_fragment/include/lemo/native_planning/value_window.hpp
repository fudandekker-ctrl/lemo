#pragma once
#include <duckdb/common/enums/expression_type.hpp>
namespace duckdb { class BoundWindowExpression; class LogicalType; }
namespace lemo {
// Authenticate the pinned DuckDB kernel without Catalyst or planning state.
void validate_native_value_window(const duckdb::BoundWindowExpression &, const duckdb::LogicalType &,
    bool ignore_nulls, duckdb::ExpressionType kind = duckdb::ExpressionType::WINDOW_NTH_VALUE);
void validate_native_nth_value_window(const duckdb::BoundWindowExpression &);
void validate_native_last_value_window(const duckdb::BoundWindowExpression &);
void validate_native_lead_lag_window(const duckdb::BoundWindowExpression &);
} // namespace lemo
