#pragma once
#include "cspark/native_planning/planning_connection.hpp"
#include "cspark/catalyst/trees/planning_fields.hpp"
#include "cspark/catalyst/optimizer/optimize_window_functions.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/planner/expression/bound_window_expression.hpp>
namespace cspark {
execution::PlanningBorrow<const catalyst::NthValue> bind_native_nth_value(duckdb::Connection &, const execution::PlanningBorrow<const catalyst::NthValue> &);
execution::PlanningBorrow<const catalyst::OptimizeWindowFunctionsBackend> make_native_window_functions_backend(
    catalyst::PlanningOwnerAccess &, NativePlanningConnection);
duckdb::unique_ptr<duckdb::BoundWindowExpression> compile_native_nth_value_window_expression(
    duckdb::Connection &, const catalyst::WindowExpression &, const catalyst::AttributeSeq &input);
} // namespace cspark
