#include "schema_fixture.hpp"
#include "expression_builders.hpp"
#pragma once
#include "native_task_fragment_fixture.hpp"

namespace cspark::test {
// Fixed grouped SUM data for scheduling and Shuffle contracts. Keep the
// DECIMAL boundary explicit; binding and partition proofs are production APIs.
inline NativeQuery grouped_sum_query_fixture(const std::string &name, const TableDefinition &source,
                                             bool final = false) {
    auto query = scan_query_fixture(name, source);
    auto &block = query.native_blocks.front();
    block.aggregation = true;
    const auto key = query_column(query, 1, source.schema[0].name);
    block.groups = {key};
    const DataType decimal{TypeKind::Decimal, 38, 0};
    block.aggregates = {{"sum", decimal, {cast_expression(query_column(query, 1, source.schema[1].name), decimal)}}};
    query_outputs(query, {{"user_id", key}, {final ? "total" : "partial_sum", aggregate_reference(decimal, 1)}});
    return query;
}
// Single-Task dependency fixtures retain the complete input of each branch.
// Source identities dependency_0..N map to the caller's original parent order.
inline NativeTaskFragment native_dependency_fragment(uint32_t inputs) {
    if (!inputs || inputs > 3) throw std::invalid_argument("invalid native dependency fixture arity");
    NativeQuery merged; merged.native_query_version = 19; merged.relational = LogicalPlan{};
    const TableDefinition source({"/fixture/input.parquet"}, raw_schema());
    TableCatalog tables;
    for (uint32_t i = 0; i < inputs; ++i) {
        const auto name = "dependency_" + std::to_string(i);
        auto branch = scan_query_fixture(name, source);
        auto relation = branch.relational->relations.front(); relation.id = i + 1;
        merged.relational->relations.push_back(std::move(relation));
        branch.native_blocks.front().inputs.front().source = i + 1;
        merged.native_blocks.push_back(std::move(branch.native_blocks.front()));
        tables.emplace(name, source);
    }
    merged.native_root = 1;
    for (uint32_t branch = 2; branch <= inputs; ++branch) {
        NativeQueryBlock combined; combined.kind = NativeQueryKind::UnionAll;
        combined.left = merged.native_root; combined.right = branch; combined.output_schema = raw_schema();
        merged.native_blocks.push_back(std::move(combined)); merged.native_root = merged.native_blocks.size();
    }
    if (inputs > 1) merged = ordered_dependency_query_fixture(std::move(merged));
    auto fragment = fixed_task_fragment(merged, tables);
    const auto scope = inputs == 1 ? NativePartitionScope::RowLocal : NativePartitionScope::Single;
    if (fragment.sources.size() != inputs || fragment.partitioning.scope != scope)
        throw std::invalid_argument("native dependency fixture changed its complete input contract");
    return fragment;
}
// Preserve explicit file Tasks and Hash buckets; binding supplies RowLocal proof.
inline ExecutionPlan native_partitioned_scan(const std::vector<std::filesystem::path> &files,
                                            uint32_t partitions = 2) {
    if (files.empty() || !partitions || partitions > 4096)
        throw std::invalid_argument("invalid native scan fixture domain");
    const TableDefinition source(files, raw_schema());
    PlanStage scan;
    scan.native_fragment = fixed_task_fragment(scan_query_fixture("scan_input", source), {{"scan_input", source}});
    if (scan.native_fragment->partitioning.scope != NativePartitionScope::RowLocal || scan.native_fragment->sources.size() != 1)
        throw std::invalid_argument("native scan fixture lacks RowLocal proof");
    scan.exchanges = {{1, 0, ExchangeKind::Hash, partitions, 1}};
    for (const auto &file : files) {
        PlanTask task; task.id = scan.tasks.size();
        task.inputs = {{"file://"+std::filesystem::absolute(file).lexically_normal().string(), {}}};
        task.input_ports = {{scan.native_fragment->sources.front().port, {0}, PartitionReadKind::Source, 0}};
        task.output_ports = {{0, OutputLayout::Hash, partitions, 0, 1}};
        scan.tasks.push_back(std::move(task));
    }
    ExecutionPlan plan; plan.partition_count = partitions; plan.partition_rule = PartitionRule::DuckDBHash;
    plan.stages = {scan}; validate_plan(plan); return plan;
}
// Lifecycle/statistics fixtures need a dependency graph, not a local aggregate.
// Keep one scan Task per file and one consumer per original Hash bucket.
inline ExecutionPlan native_shuffle_tasks(const std::vector<std::filesystem::path> &files,
                                         uint32_t partitions = 2) {
    auto plan = native_partitioned_scan(files, partitions);
    PlanStage consume; consume.id = 1; consume.native_fragment = plan.stages.front().native_fragment;
    for (uint32_t bucket = 0; bucket < partitions; ++bucket) {
        PlanTask task; task.id = bucket;
        PlanInputPort port{consume.native_fragment->sources.front().port, {}, PartitionReadKind::Shuffle, 1};
        for (const auto &producer : plan.stages.front().tasks) {
            port.inputs.push_back(task.inputs.size());
            task.inputs.push_back({{}, ProducerPartition{0, producer.id, bucket, 0}});
        }
        task.input_ports = {port}; task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
        consume.tasks.push_back(std::move(task));
    }
    plan.stages.push_back(std::move(consume)); plan.result_stage = 1; validate_plan(plan); return plan;
}
// The original two-sided Hash Join topology, with production-native fragments.
inline ExecutionPlan native_join_tasks(const std::vector<std::filesystem::path> &left,
                                      const std::vector<std::filesystem::path> &right, uint32_t partitions = 2) {
    auto plan = native_partitioned_scan(left, partitions);
    auto rhs = native_partitioned_scan(right, partitions).stages.front();
    rhs.id = 1; rhs.exchanges.front().id = 2; plan.stages.push_back(rhs);
    const TableDefinition lhs(left, raw_schema()), right_source(right, raw_schema());
    auto query = scan_query_fixture("join_left", lhs);
    TableDefinition fixed({}, right_source.schema); fixed.snapshot = right_source.snapshot;
    query.relational->relations.push_back({2, "join_right", "r", fixed});
    auto &block = query.native_blocks.front(); block.inputs.push_back({2, 0, "r", right_source.schema});
    block.joins.push_back({2, 0, 0, NativeJoinKind::Inner, {}});
    block.joins.push_back({0, 1, 2, NativeJoinKind::Inner,
        comparison_expression("=", query_column(query, 1, "user_id"), query_column(query, 2, "user_id"))});
    block.join_root = 3;
    query_outputs(query, {{"user_id", query_column(query, 1, "user_id")},
        {"left_amount", query_column(query, 1, "amount")}, {"right_amount", query_column(query, 2, "amount")}});
    PlanStage join; join.id = 2;
    join.native_fragment = fixed_task_fragment(query, {{"join_left", lhs}, {"join_right", right_source}});
    if (join.native_fragment->partitioning.scope != NativePartitionScope::HashJoin ||
        join.native_fragment->partitioning.keys.size() != 2 || join.native_fragment->sources.size() != 2)
        throw std::invalid_argument("native Join fixture lacks HashJoin proof");
    for (uint32_t bucket = 0; bucket < partitions; ++bucket) {
        PlanTask task; task.id = bucket;
        for (const auto &input : join.native_fragment->sources) {
            if (input.identity != "join_left" && input.identity != "join_right")
                throw std::invalid_argument("unknown native Join fixture source");
            const auto side = input.identity == "join_left" ? 0u : 1u;
            PlanInputPort port{input.port, {}, PartitionReadKind::Shuffle, side + 1};
            for (const auto &producer : plan.stages[side].tasks) {
                port.inputs.push_back(task.inputs.size());
                task.inputs.push_back({{}, ProducerPartition{side, producer.id, bucket, 0}});
            }
            task.input_ports.push_back(std::move(port));
        }
        task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}}; join.tasks.push_back(std::move(task));
    }
    plan.stages.push_back(std::move(join)); plan.result_stage = 2; validate_plan(plan); return plan;
}
} // namespace cspark::test
