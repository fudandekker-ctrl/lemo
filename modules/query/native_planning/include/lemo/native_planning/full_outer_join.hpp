#pragma once
#include <duckdb/main/connection.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
namespace lemo {
// Exact builtin binding used only for a frozen, complete Full BNLJ build.
duckdb::unique_ptr<duckdb::BoundWindowExpression> native_full_join_row_number(duckdb::Connection &);
}
