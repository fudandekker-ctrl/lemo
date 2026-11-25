// Native computation adaptation of fixed Spark 4.0.1 EvalPythonExec.
#pragma once
#include "lemo/execution/basic_physical_operators.hpp"
namespace lemo {
// Projection-shaped scalar computation only. UDTF is intentionally a different
// relational shape. The original Eval remains the RDD/Task physical identity.
bool is_native_projection(const execution::SparkPlan::Ptr &);
// Ephemeral compile view; never execute it or install it as the RDD region.
// Output attributes retain original ExprIds, nullable facts and metadata.
execution::PlanningBorrow<const execution::ProjectExec> native_project_view(const execution::SparkPlan::Ptr &);
} // namespace lemo
