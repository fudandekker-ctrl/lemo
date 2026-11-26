#pragma once
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include "lemo/catalyst/optimizer/optimize_window_functions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/planner/expression/bound_window_expression.hpp>
namespace lemo {
execution::PlanningBorrow<const catalyst::NthValue> bind_native_nth_value(duckdb::Connection &, const execution::PlanningBorrow<const catalyst::NthValue> &);
// Shared by LP lowering and Task admission/restoration; authenticates the
// fixed native kernel before allowing its IGNORE NULLS modifier.
void validate_native_nth_value_window(const duckdb::BoundWindowExpression &);
duckdb::unique_ptr<duckdb::BoundWindowExpression> restore_native_nth_value(duckdb::Connection &, const catalyst::NthValue &);
execution::PlanningBorrow<const catalyst::OptimizeWindowFunctionsBackend> make_native_window_functions_backend(
    catalyst::PlanningOwnerAccess &, NativePlanningConnection);
duckdb::unique_ptr<duckdb::BoundWindowExpression> compile_native_nth_value_window_expression(
    duckdb::Connection &, const catalyst::WindowExpression &, const catalyst::AttributeSeq &input);
} // namespace lemo
