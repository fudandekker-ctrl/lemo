#pragma once
#include "cspark/plan/plan.hpp"
#include <algorithm>
#include <stdexcept>
#include <set>
#include <limits>

namespace cspark::test {
// Small typed values for lifecycle tests; no SQL parser or retired task protocol.
inline Expression field(const ColumnField &value, uint32_t child = 0) {
    // LocalPlan columns identify a zero-based child, not a SQL relation binding.
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Column, value.type, value.nullable, child, value.id, {}, value.name, 0, {}});
}
inline LocalPlan identity_fragment(const Schema &schema) {
    LocalPlan plan; plan.inputs = {{0, schema}};
    LocalPlanNode input; input.schema = schema;
    plan.nodes = {input}; plan.outputs = {{0, 0, true}};
    return plan;
}
inline LocalPlan aggregate_fragment(bool final = false, int64_t scale = 1) {
    const auto input = final ? partial_sum_schema() : raw_schema();
    auto plan = identity_fragment(input);
    LocalPlanNode aggregate; aggregate.id = 1; aggregate.kind = LocalNodeKind::Aggregate;
    aggregate.children = {0}; aggregate.schema = final ? total_schema() : partial_sum_schema();
    aggregate.expressions = {field(input[0])};
    auto argument = field(input[1]);
    if (scale != 1) argument = arithmetic_expression(ExpressionKind::Multiply,argument, integer_expression(scale));
    aggregate.aggregates = {{LocalAggregateKind::Sum, argument}};
    plan.nodes.push_back(aggregate); plan.outputs[0].node = 1;
    return plan;
}
inline const Schema &output_schema(const LocalPlan &plan) {
    const auto node = std::find_if(plan.nodes.begin(), plan.nodes.end(),
        [&](const auto &value) { return value.id == plan.outputs.at(0).node; });
    if (node == plan.nodes.end()) throw std::invalid_argument("fixture output missing");
    return node->schema;
}
inline void execution_error(LocalPlan &plan) {
    const auto schema = output_schema(plan);
    LocalPlanNode project; project.id = 1;
    for (const auto &node : plan.nodes) project.id = std::max(project.id, node.id + 1);
    project.kind = LocalNodeKind::Project; project.children = {plan.outputs[0].node}; project.schema = schema;
    for (const auto &column : schema) project.expressions.push_back(field(column));
    const auto overflow = arithmetic_expression(ExpressionKind::Add,
        integer_expression(std::numeric_limits<int64_t>::max()), integer_expression(1));
    project.expressions.back() = cast_expression(arithmetic_expression(ExpressionKind::Add,field(schema.back()),
        cast_expression(overflow, schema.back().type)), schema.back().type);
    plan.version = std::max(plan.version, 5u);
    plan.outputs[0].node = project.id; plan.nodes.push_back(std::move(project));
}
// Consume a real generated relation before producing the same input rows. This
// keeps cancellation/failure scenarios in the normal fragment executor.
inline void slow_fragment(LocalPlan &plan, int64_t rows) {
    if (rows <= 0) throw std::invalid_argument("invalid fixture workload");
    const auto schema = output_schema(plan);
    uint32_t id = 1; for (const auto &node : plan.nodes) id = std::max(id, node.id + 1);
    LocalPlanNode series; series.id = id; series.kind = LocalNodeKind::IntegerSeries;
    series.schema = {{1000, "value", {}, false}, {1001, "ordinality", {}, false}};
    series.expressions = {integer_expression(0), integer_expression(rows - 1), integer_expression(1)};
    LocalPlanNode aggregate; aggregate.id = id + 1; aggregate.kind = LocalNodeKind::Aggregate;
    aggregate.children = {series.id}; aggregate.schema = {{1002, "work", {TypeKind::Decimal, 38, 0}, true}};
    aggregate.aggregates = {{LocalAggregateKind::Sum, scalar_expression("mod", {field(series.schema[0]), integer_expression(997)})}};
    LocalPlanNode join; join.id = id + 2; join.kind = LocalNodeKind::NestedLoopJoin;
    join.children = {plan.outputs[0].node, aggregate.id}; join.schema = schema;
    join.predicate = comparison_expression(">=", field(aggregate.schema[0], 1), cast_expression(integer_expression(0), aggregate.schema[0].type));
    for (const auto &column : schema) join.expressions.push_back(field(column));
    plan.version = std::max(plan.version, 63u);
    plan.nodes.insert(plan.nodes.end(), {series, aggregate, join}); plan.outputs[0].node = join.id;
}
inline TaskSpec task(TaskIdentity identity, std::vector<TaskInput> inputs,
                     std::filesystem::path directory, LocalPlan fragment,
                     TaskOutputPort output = {0, OutputLayout::Single, 1, 0, 0}) {
    TaskSpec result; result.identity = std::move(identity); result.inputs = std::move(inputs);
    result.output_directory = std::move(directory); result.local_plan = std::move(fragment);
    if (!result.local_plan->inputs.empty()) {
        TaskInputPort port; port.port = 0;
        for (uint32_t i = 0; i < result.inputs.size(); ++i) port.inputs.push_back(i);
        result.input_ports = {port};
    }
    result.output_ports = {output}; return result;
}
inline PlanTask source_task(uint32_t id, std::vector<PlanInput> inputs,
                            TaskOutputPort output = {0, OutputLayout::Single, 1, 0, 0}) {
    PlanTask result; result.id = id; result.inputs = std::move(inputs);
    PlanInputPort port; port.port = 0;
    for (uint32_t i = 0; i < result.inputs.size(); ++i) port.inputs.push_back(i);
    result.input_ports = {port}; result.output_ports = {output}; return result;
}
inline ExecutionPlan partitioned_scan(const std::vector<std::filesystem::path> &files, uint32_t partitions = 2) {
    ExecutionPlan plan; plan.partition_count = partitions;
    PlanStage source; source.local_plan = identity_fragment(raw_schema());
    source.exchanges = {{1, 0, ExchangeKind::Hash, partitions, 1}};
    for (const auto &file : files) source.tasks.push_back(source_task(static_cast<uint32_t>(source.tasks.size()),
        {{std::filesystem::absolute(file).lexically_normal(), {}}}, {0, OutputLayout::Hash, partitions, 0, 1}));
    // A selected result may itself expose Hash buckets.
    plan.stages = {source}; return plan;
}
inline ExecutionPlan aggregate_tasks(const std::vector<std::filesystem::path> &files, uint32_t partitions = 2) {
    auto plan = partitioned_scan(files, partitions); plan.stages[0].local_plan = aggregate_fragment();
    PlanStage reduce; reduce.id = 1; reduce.local_plan = aggregate_fragment(true);
    for (uint32_t bucket = 0; bucket < partitions; ++bucket) {
        PlanTask value; value.id = bucket; PlanInputPort port; port.port = 0;
        port.kind = PartitionReadKind::Shuffle; port.exchange = 1;
        for (const auto &source : plan.stages[0].tasks) {
            port.inputs.push_back(static_cast<uint32_t>(value.inputs.size()));
            value.inputs.push_back({{}, ProducerPartition{0, source.id, bucket, 0}});
        }
        value.input_ports = {port}; value.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
        reduce.tasks.push_back(std::move(value));
    }
    plan.stages.push_back(std::move(reduce)); plan.result_stage = 1; return plan;
}
// Fixed two-sided Hash Join data for Shuffle/AQE contracts. No strategy selection.
inline ExecutionPlan join_tasks(const std::vector<std::filesystem::path> &left,
                                const std::vector<std::filesystem::path> &right, uint32_t partitions = 2) {
    auto plan = partitioned_scan(left, partitions);
    auto rhs = partitioned_scan(right, partitions).stages.front(); rhs.id = 1; rhs.exchanges[0].id = 2;
    plan.stages.push_back(rhs);
    const auto source = raw_schema();
    LocalPlan local; local.inputs = {{0, source}, {1, source}};
    LocalPlanNode l; l.id = 0; l.input_port = 0; l.schema = source;
    auto r = l; r.id = 1; r.input_port = 1;
    LocalPlanNode join; join.id = 2; join.kind = LocalNodeKind::InnerJoin; join.children = {0, 1};
    join.schema = joined_schema(); join.predicate = comparison_expression("=", field(source[0]), field(source[0], 1));
    join.expressions = {field(source[0]), field(source[1]), field(source[1], 1)};
    local.nodes = {l, r, join}; local.outputs = {{0, 2, true}};
    PlanStage reduce; reduce.id = 2; reduce.local_plan = local;
    for (uint32_t bucket = 0; bucket < partitions; ++bucket) {
        PlanTask task; task.id = bucket;
        for (uint32_t side = 0; side < 2; ++side) {
            PlanInputPort port; port.port = side; port.kind = PartitionReadKind::Shuffle; port.exchange = side + 1;
            for (const auto &producer : plan.stages[side].tasks) {
                port.inputs.push_back(task.inputs.size());
                task.inputs.push_back({{}, ProducerPartition{side, producer.id, bucket, 0}});
            }
            task.input_ports.push_back(port);
        }
        task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}}; reduce.tasks.push_back(task);
    }
    plan.stages.push_back(reduce); plan.result_stage = 2; return plan;
}
inline LocalPlan constant_rows(const Schema &schema, std::vector<Expression> values) {
    LocalPlan plan; plan.version = 52;
    LocalPlanNode node; node.kind = LocalNodeKind::Values; node.schema = schema; node.expressions = std::move(values);
    plan.nodes = {node}; plan.outputs = {{0, 0, true}}; return plan;
}
inline void check_selection(bool condition, const char *reason) {
    if (!condition) throw std::invalid_argument(reason);
}
inline std::vector<TaskInput> selected_partition(const std::vector<ResultManifest> &selected, uint32_t partition) {
    check_selection(!selected.empty(), "no selected producer results");
    std::set<std::pair<uint32_t, uint32_t>> producers;
    const auto &query = selected.front().identity.query_id;
    const auto stage = selected.front().identity.stage_id;
    std::vector<TaskInput> inputs;
    for (const auto &result : selected) {
        check_selection(result.identity.query_id == query && result.identity.stage_id == stage &&
                result.operation == TaskOperation::LocalPlan,
                "incompatible producer result");
        check_selection(producers.insert({result.identity.stage_id, result.identity.task_id}).second,
                "multiple attempts selected for one producer");
        size_t matches = 0;
        for (const auto &file : result.outputs) {
            if (file.port == 0 && file.partition == partition) {
                inputs.push_back({file.path, file.bytes});
                ++matches;
            }
        }
        check_selection(matches == 1, "missing/duplicate selected partition");
    }
    return inputs;
}
} // namespace cspark::test
