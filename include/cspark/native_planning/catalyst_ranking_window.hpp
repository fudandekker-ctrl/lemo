#pragma once
#include "cspark/catalyst/expressions/ranking_window_functions.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/planner/expression/bound_window_expression.hpp>
namespace cspark {
execution::PlanningBorrow<const catalyst::RankingWindowFunction> bind_native_ranking_window(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::RankingWindowFunction> &);
// Complete native window specification with slot-based references. The local
// plan caller rebases slots to its child's column bindings, as for other
// Catalyst expression adapters. This is not a scalar expression evaluator.
duckdb::unique_ptr<duckdb::BoundWindowExpression> compile_native_ranking_window_expression(
    duckdb::Connection &, const catalyst::WindowExpression &, const catalyst::AttributeSeq &input);
} // namespace cspark
