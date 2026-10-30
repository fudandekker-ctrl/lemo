#include "../../legacy_planning_api.hpp"
#include <stdexcept>

namespace cspark {
namespace {
TableDefinition source(const std::vector<std::filesystem::path> &inputs) {
    if (inputs.empty() || inputs.size() > 10000) throw std::invalid_argument("invalid source file count");
    for (const auto &input : inputs) if (input.empty()) throw std::invalid_argument("empty source path");
    return TableDefinition(inputs, raw_schema());
}
LogicalPlan single_source(const std::vector<std::filesystem::path> &inputs) {
    LogicalPlan plan;
    plan.relations = {{1, "input", "s", source(inputs)}};
    return plan;
}
}
ExecutionPlan scan_plan(const std::vector<std::filesystem::path> &inputs, uint32_t partitions) {
    auto plan = single_source(inputs);
    const auto schema = raw_schema();
    for (const auto &field : schema)
        plan.projections.push_back({field.name, bind_column(1, "s", schema, field.name), AggregateFunction::None});
    plan.output_schema = schema;
    return lower_logical_plan(plan, partitions);
}
ExecutionPlan aggregate_plan(const std::vector<std::filesystem::path> &inputs, uint32_t partitions, const std::string &map_sql) {
    if (!map_sql.empty()) return legacy::aggregate_plan(inputs, partitions, map_sql);
    auto plan = single_source(inputs);
    const auto schema = raw_schema();
    plan.group_key = bind_column(1, "s", schema, "user_id");
    plan.projections = {{"user_id", plan.group_key, AggregateFunction::None},
        {"total", bind_column(1, "s", schema, "amount"), AggregateFunction::Sum}};
    plan.output_schema = total_schema();
    return lower_logical_plan(plan, partitions);
}
ExecutionPlan inner_join_plan(const std::vector<std::filesystem::path> &left,
    const std::vector<std::filesystem::path> &right, uint32_t partitions) {
    if (left.size() + right.size() > 10000) throw std::invalid_argument("invalid join input counts");
    LogicalPlan plan;
    const auto schema = raw_schema();
    plan.relations = {{1, "left", "l", source(left)}, {2, "right", "r", source(right)}};
    auto key = bind_column(1, "l", schema, "user_id");
    plan.join_condition = comparison_expression("=", key, bind_column(2, "r", schema, "user_id"));
    plan.projections = {{"user_id", key, AggregateFunction::None},
        {"left_amount", bind_column(1, "l", schema, "amount"), AggregateFunction::None},
        {"right_amount", bind_column(2, "r", schema, "amount"), AggregateFunction::None}};
    plan.output_schema = joined_schema();
    return lower_logical_plan(plan, partitions);
}
} // namespace cspark
