#pragma once
#include "lemo/execution/spark_plan.hpp"

namespace lemo::execution::joins { class ShuffledJoin; }
namespace lemo {
// Normalize source Stage/read wrappers for the existing native Task comparison.
// This does not choose or install an adaptive plan or retain a planning object.
execution::SparkPlan::Ptr native_adaptive_task_plan(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr);
bool is_source_round_robin_rebalance(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr);
execution::SparkPlan::Ptr terminal_row_local_input(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr);
// Finds the Result's Join through row-local operators which cannot change its input domain.
execution::PlanningBorrow<const execution::joins::ShuffledJoin> terminal_source_skew_join(
    execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr);
execution::SparkPlan::Ptr terminal_skew_join_read(execution::PlanningOwnerAccess &,
    execution::PlanningBorrow<const execution::joins::ShuffledJoin>, execution::SparkPlan::Ptr);
uint32_t terminal_skew_join_format(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const execution::joins::ShuffledJoin>);
} // namespace lemo
