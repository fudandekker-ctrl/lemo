#pragma once
#include "lemo/plan/plan.hpp"

namespace lemo {
// Configure the existing result tasks to write table candidates. No new Stage,
// shuffle, or transaction commit is introduced. Target constraints are checked
// by the output writer, independently of the fragment's inferred nullability.
void plan_table_output(ExecutionPlan &plan, const LogicalSchema &target, bool count_matched_rows = false);

namespace table_output_detail {
// Internal handoff for a complete writer action. The caller authenticates
// the original Job before adapting a proven empty input. On rejection the
// read plan keeps its original output and the caller retains its proof.
std::shared_ptr<const ExecutionPlanValidation> bind(ExecutionPlan &, TableOutput,
    const std::shared_ptr<const ExecutionPlanValidation> &read_definition);
} // namespace table_output_detail
} // namespace lemo
