#pragma once
#include "lemo/plan/plan.hpp"

namespace lemo {
// Configure the existing result tasks to write table candidates. No new Stage,
// shuffle, or transaction commit is introduced. Target constraints are checked
// by the output writer, independently of the fragment's inferred nullability.
void plan_table_output(ExecutionPlan &plan, const LogicalSchema &target, bool count_matched_rows = false);

} // namespace lemo
