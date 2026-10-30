#include "../../legacy_planning_api.hpp"
#include <stdexcept>

namespace cspark::legacy {
namespace {
void require(bool value, const std::string &message) {
    if (!value) throw std::runtime_error("execution plan: " + message);
}
std::pair<Schema, Schema> schemas(TaskOperation op) {
    switch (op) {
    case TaskOperation::PartialSum: return {raw_schema(), partial_sum_schema()};
    case TaskOperation::FinalSum: return {partial_sum_schema(), total_schema()};
    case TaskOperation::PartitionRows: return {raw_schema(), raw_schema()};
    case TaskOperation::InnerJoin: return {raw_schema(), joined_schema()};
    case TaskOperation::ScanProject: case TaskOperation::HashProject: case TaskOperation::JoinProject: case TaskOperation::WriteTable: case TaskOperation::BroadcastRows: case TaskOperation::LocalPlan: break;
    }
    throw std::runtime_error("execution plan: unknown operation");
}
PlanStage source_stage(const std::vector<std::filesystem::path> &files, TaskOperation op, const std::string &sql) {
    require(!files.empty() && files.size() <= 10000, "invalid source file count");
    auto types = schemas(op);
    PlanStage stage{0, op, {types.first, types.second, sql}, {}};
    for (size_t i = 0; i < files.size(); ++i) {
        require(!files[i].empty(), "empty source path");
        stage.tasks.push_back({static_cast<uint32_t>(i), {{std::filesystem::absolute(files[i]).lexically_normal(), {}}}, {0, 0}});
    }
    return stage;
}
}
ExecutionPlan scan_plan(const std::vector<std::filesystem::path> &inputs, uint32_t partitions) {
    ExecutionPlan plan;
    plan.partition_count = partitions;
    plan.stages.push_back(source_stage(inputs, TaskOperation::PartitionRows, "SELECT user_id, amount FROM input"));
    validate_plan(plan);
    return plan;
}

ExecutionPlan aggregate_plan(const std::vector<std::filesystem::path> &inputs, uint32_t partitions, const std::string &map_sql) {
    require(partitions > 0 && partitions <= 10000, "invalid partition count");
    ExecutionPlan plan;
    plan.partition_count = partitions; plan.result_stage = 1;
    plan.stages.push_back(source_stage(inputs, TaskOperation::PartialSum, map_sql.empty() ?
        "SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,0)) AS partial_sum FROM input GROUP BY user_id" : map_sql));
    PlanStage reduce{1, TaskOperation::FinalSum, {partial_sum_schema(), total_schema(),
                     "SELECT user_id, SUM(partial_sum) AS total FROM input GROUP BY user_id"}, {}};
    for (uint32_t p = 0; p < partitions; ++p) {
        PlanTask task{p, {}, {p, 0}};
        for (const auto &source : plan.stages[0].tasks) task.inputs.push_back({{}, ProducerPartition{0, source.id, p}});
        reduce.tasks.push_back(std::move(task));
    }
    plan.stages.push_back(std::move(reduce));
    validate_plan(plan);
    return plan;
}

ExecutionPlan inner_join_plan(const std::vector<std::filesystem::path> &left,
                              const std::vector<std::filesystem::path> &right, uint32_t partitions) {
    require(!left.empty() && !right.empty() && left.size() + right.size() <= 10000, "invalid join input counts");
    require(partitions > 0 && partitions <= 10000, "invalid partition count");
    auto files = left; files.insert(files.end(), right.begin(), right.end());
    ExecutionPlan plan;
    plan.partition_count = partitions; plan.result_stage = 1;
    plan.stages.push_back(source_stage(files, TaskOperation::PartitionRows, "SELECT user_id, amount FROM input"));
    PlanStage join{1, TaskOperation::InnerJoin, {raw_schema(), joined_schema(),
        "SELECT l.user_id, l.amount AS left_amount, r.amount AS right_amount FROM left_input l "
        "INNER JOIN right_input r ON l.user_id = r.user_id"}, {}};
    for (uint32_t p = 0; p < partitions; ++p) {
        PlanTask task{p, {}, {p, static_cast<uint32_t>(left.size())}};
        for (const auto &source : plan.stages[0].tasks) task.inputs.push_back({{}, ProducerPartition{0, source.id, p}});
        join.tasks.push_back(std::move(task));
    }
    plan.stages.push_back(std::move(join));
    validate_plan(plan);
    return plan;
}
} // namespace cspark
