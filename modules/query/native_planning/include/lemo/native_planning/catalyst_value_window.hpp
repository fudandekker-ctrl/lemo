#pragma once
#include "lemo/duckdb/semantic.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include "lemo/catalyst/expressions/nth_value.hpp"
#include "lemo/catalyst/optimizer/optimize_window_functions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/planner/expression/bound_window_expression.hpp>
namespace lemo {
execution::PlanningBorrow<const catalyst::NthValue> bind_native_nth_value(duckdb::Connection &, const execution::PlanningBorrow<const catalyst::NthValue> &);
// Bind typed slots only. The actual default stays inside the window call.
duckdb::LogicalType bind_native_lead_lag_default_type(duckdb::Connection &, catalyst::NativeValueWindowKind,
    const duckdb::LogicalType &input, const duckdb::LogicalType &fallback);
// Shared by LP lowering and Task admission/restoration; authenticates the
// fixed native kernel before allowing its IGNORE NULLS modifier.
execution::PlanningBorrow<const catalyst::LeadLag> bind_native_lead_lag(duckdb::Connection &, const execution::PlanningBorrow<const catalyst::LeadLag> &);
// The direct kernel always uses typed NULL defaults. Its consumer installs
// the lazy default CASE and a separate presence kernel over one input slot.
duckdb::unique_ptr<duckdb::BoundWindowExpression> compile_native_lead_lag_kernel(
    duckdb::Connection &, const catalyst::WindowExpression &, const catalyst::AttributeSeq &, bool presence = false);
duckdb::unique_ptr<duckdb::BoundWindowExpression> bind_native_last_value_window(
    duckdb::Connection &, const duckdb::LogicalType &, bool ignore_nulls);
duckdb::unique_ptr<duckdb::BoundWindowExpression> restore_native_nth_value(duckdb::Connection &, const catalyst::NthValue &);
execution::PlanningBorrow<const catalyst::OptimizeWindowFunctionsBackend> make_native_window_functions_backend(
    catalyst::PlanningOwnerAccess &, NativePlanningConnection);
duckdb::unique_ptr<duckdb::BoundWindowExpression> compile_native_nth_value_window_expression(
    duckdb::Connection &, const catalyst::WindowExpression &, const catalyst::AttributeSeq &input);
duckdb::unique_ptr<duckdb::BoundWindowExpression> compile_native_runtime_value_window(
    duckdb::Connection &, const catalyst::WindowExpression &, const catalyst::AttributeSeq &);
} // namespace lemo
