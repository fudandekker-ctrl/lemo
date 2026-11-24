#pragma once
#include "cspark/catalyst/optimizer/optimize_window_functions.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/planner/expression/bound_window_expression.hpp>
namespace cspark {
execution::PlanningBorrow<const catalyst::NthValue> bind_native_nth_value(duckdb::Connection &, const execution::PlanningBorrow<const catalyst::NthValue> &);
std::shared_ptr<const catalyst::OptimizeWindowFunctionsBackend> make_native_window_functions_backend(std::shared_ptr<duckdb::Connection>);
duckdb::unique_ptr<duckdb::BoundWindowExpression> compile_native_nth_value_window_expression(
    duckdb::Connection &, const catalyst::WindowExpression &, const catalyst::AttributeSeq &input);
} // namespace cspark
