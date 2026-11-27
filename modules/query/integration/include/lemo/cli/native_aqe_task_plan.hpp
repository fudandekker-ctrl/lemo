#pragma once
#include "lemo/execution/spark_plan.hpp"

namespace lemo {
// Normalize source Stage/read wrappers for the existing native Task comparison.
// This does not choose or install an adaptive plan or retain a planning object.
execution::SparkPlan::Ptr native_adaptive_task_plan(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr);
} // namespace lemo
