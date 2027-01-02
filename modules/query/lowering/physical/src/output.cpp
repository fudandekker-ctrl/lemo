#include "lemo/compilation/table_output.hpp"
#include <algorithm>
#include <stdexcept>
#include <utility>

namespace lemo {
std::shared_ptr<const ExecutionPlanValidation> table_output_detail::bind(ExecutionPlan &plan, TableOutput output,
        const std::shared_ptr<const ExecutionPlanValidation> &read_definition) {
    // Standalone callers have no Job proof. Keep the mandatory read
    // validation so the writer can reuse the unchanged producer stages.
    auto baseline = read_definition;
    PlanValidationReuse reuse;
    if (!baseline) validate_plan_reusing(plan, {}, baseline, reuse);
    auto result = std::find_if(plan.stages.begin(), plan.stages.end(),
        [&](const auto &stage) { return stage.id == plan.result_stage; });
    if (result == plan.stages.end() || result->table_output || !result->exchanges.empty() ||
            output.port != plan.result_port || output.port != 0)
        throw std::invalid_argument("table output planning: expected a terminal native read result");

    // A valid native writer already has one complete output per Task.
    // Keep the actual ports and validate the full target against them,
    // including the managed destination and any UPDATE marker.
    std::shared_ptr<const ExecutionPlanValidation> definition;
    result->table_output.emplace(std::move(output));
    try {
        validate_plan_reusing(plan, baseline, definition, reuse);
    } catch (...) {
        result->table_output.reset();
        throw;
    }
    return definition;
}

void plan_table_output(ExecutionPlan &plan, const LogicalSchema &target, bool count_matched_rows) {
    TableOutput output{plan.result_port, target};
    output.count_matched_rows = count_matched_rows;
    table_output_detail::bind(plan, std::move(output), {});
}
} // namespace lemo
