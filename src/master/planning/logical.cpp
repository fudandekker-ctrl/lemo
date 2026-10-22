#include "cspark/master/planning.hpp"
#include "cspark/storage/uri.hpp"
#include <algorithm>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool valid, const std::string &message) {
    if (!valid) throw std::invalid_argument("logical plan: " + message);
}
std::vector<PlanInput> sources(const TableDefinition &source) {
    std::vector<PlanInput> inputs;
    for (const auto &file : source.files) {
        require(!file.empty(), "empty source path");
        inputs.push_back({std::filesystem::absolute(file).lexically_normal(), {}});
    }
    for (const auto &uri : source.object_uris) {
        validate_object_uri(uri); inputs.push_back({{}, {}, uri});
    }
    if (source.empty_source) inputs.push_back({{}, {}, {}, true});
    return inputs;
}
}
ExecutionPlan lower_logical_plan(const LogicalPlan &logical, uint32_t partitions, JoinStrategy strategy) {
    validate_logical_plan(logical);
    require(partitions > 0 && partitions <= 10000, "partition count outside 1..10000");
    require(strategy == JoinStrategy::Shuffle || strategy == JoinStrategy::BroadcastRight || strategy == JoinStrategy::Auto, "invalid join strategy");
    std::string decision;
    if (strategy == JoinStrategy::Auto) {
        strategy = JoinStrategy::Shuffle;
        decision = "auto: shuffle (no join)";
        if (logical.join_condition) {
            const auto &right = logical.relations[1].definition;
            const auto &left = logical.relations[0].definition;
            const auto probes = std::min<uint64_t>(partitions, left.files.size() + left.object_uris.size() + (left.empty_source ? 1 : 0));
            decision = "auto: shuffle (right statistics unavailable)";
            if (right.statistics) {
                const auto &stats = *right.statistics;
                const bool small = stats.data_bytes <= 8 * 1024 * 1024 && stats.rows <= 100000 &&
                    probes > 0 && stats.data_bytes <= (64 * 1024 * 1024) / probes;
                strategy = small ? JoinStrategy::BroadcastRight : JoinStrategy::Shuffle;
                decision = std::string("auto: ") + (small ? "broadcast-right" : "shuffle") +
                    " right_stored_bytes=" + std::to_string(stats.data_bytes) + " right_rows=" + std::to_string(stats.rows) +
                    " probe_tasks=" + std::to_string(probes) + " limits=8388608_bytes,100000_rows,67108864_transfer_bytes";
            }
        }
    }
    require(strategy == JoinStrategy::Shuffle || logical.join_condition, "broadcast strategy requires JOIN");
    auto attach_snapshots = [&](ExecutionPlan &plan) {
        plan.strategy_reason = decision;
        for (const auto &relation : logical.relations)
            if (relation.definition.snapshot) plan.snapshots.push_back(*relation.definition.snapshot);
    };
    const bool has_aggregate = std::any_of(logical.projections.begin(), logical.projections.end(),
        [](const auto &p) { return p.aggregate != AggregateFunction::None; });
    if (!logical.join_condition && !has_aggregate) {
        ExecutionPlan plan;
        plan.partition_count = partitions;
        const auto &source = logical.relations[0].definition;
        std::string sql = "SELECT ";
        for (size_t i = 0; i < logical.projections.size(); ++i) {
            if (i) sql += ", ";
            sql += expression_sql(logical.projections[i].expression) + " AS " + sql_identifier(logical.projections[i].name);
        }
        sql += " FROM input s";
        if (logical.filter) sql += " WHERE " + expression_sql(logical.filter);
        DatasetGraph graph;
        graph.exchange_buckets = partitions;
        graph.datasets.push_back(source_dataset(0, source.schema, logical.output_schema, sql, sources(source)));
        plan = compile_dataset_graph(graph);
        attach_snapshots(plan);
        validate_plan(plan);
        return plan;
    }
    if (has_aggregate) {
        ExecutionPlan plan;
        plan.partition_count = partitions;
        plan.partition_rule = PartitionRule::DuckDBHash;
        plan.result_stage = 1;
        const auto &source = logical.relations[0].definition;
        const auto &aggregate = *std::find_if(logical.projections.begin(), logical.projections.end(),
            [](const auto &p) { return p.aggregate != AggregateFunction::None; });
        const bool count = aggregate.aggregate == AggregateFunction::Count;
        const auto argument = aggregate.expression ? expression_sql(aggregate.expression) : "*";
        const auto key = logical.group_key ? expression_sql(logical.group_key) : "NULL::BIGINT";
        const auto value_type = count ? DataType{TypeKind::Decimal, 38, 0} : sum_type(aggregate.expression->type);
        Schema intermediate{{1, "__key", logical.group_key ? logical.group_key->type : DataType{},
                             logical.group_key ? logical.group_key->nullable : true},
                            {2, "__value", value_type, !count}};
        std::string sql = "SELECT " + key + " AS __key, CAST(" + (count ? "COUNT(" : "SUM(") + argument +
            ") AS " + type_sql(value_type) + ") AS __value FROM input s";
        if (logical.filter) sql += " WHERE " + expression_sql(logical.filter);
        if (logical.group_key) sql += " GROUP BY " + key;
        auto maps = source_dataset(0, source.schema, intermediate, sql, sources(source), "__key");
        sql = "SELECT ";
        for (size_t i = 0; i < logical.projections.size(); ++i) {
            if (i) sql += ", ";
            const auto &projection = logical.projections[i];
            sql += (projection.aggregate == AggregateFunction::None ? std::string("__key") :
                    (count ? "CAST(SUM(__value) AS BIGINT)" : "SUM(__value)")) +
                " AS " + sql_identifier(projection.name);
        }
        sql += " FROM input GROUP BY __key";
        auto reduce = dependent_dataset(1, maps, DependencyKind::HashExchange, partitions, logical.output_schema, sql);
        DatasetGraph graph;
        graph.exchange_buckets = partitions; graph.hash_rule = PartitionRule::DuckDBHash;
        graph.result_dataset = 1; graph.datasets = {std::move(maps), std::move(reduce)};
        plan = compile_dataset_graph(graph);
        attach_snapshots(plan);
        validate_plan(plan);
        return plan;
    }
    ExecutionPlan plan;
    plan.partition_count = partitions;
    plan.partition_rule = strategy == JoinStrategy::BroadcastRight ? PartitionRule::FileRoundRobin : PartitionRule::DuckDBHash;
    plan.result_stage = 2;
    for (uint32_t side = 0; side < 2; ++side) {
        const auto &relation = logical.relations[side];
        const auto &source = relation.definition;
        const auto &keys = logical.join_condition->children;
        const auto &key = keys[0]->relation_id == relation.id ? keys[0] : keys[1];
        const bool broadcast = strategy == JoinStrategy::BroadcastRight;
        PlanStage maps{side, broadcast ? (side ? TaskOperation::BroadcastRows : TaskOperation::ScanProject) : TaskOperation::HashProject,
                       source.schema, source.schema, "SELECT * FROM input", {}, broadcast ? "" : key->name};
        const auto inputs = sources(source);
        for (size_t i = 0; i < inputs.size(); ++i)
            maps.tasks.push_back({static_cast<uint32_t>(i), {inputs[i]},
                strategy == JoinStrategy::BroadcastRight && side == 0 ? static_cast<uint32_t>(i % partitions) : 0, 0});
        plan.stages.push_back(std::move(maps));
    }
    std::string sql = "SELECT ";
    for (size_t i = 0; i < logical.projections.size(); ++i) {
        if (i) sql += ", ";
        sql += expression_sql(logical.projections[i].expression) + " AS " + sql_identifier(logical.projections[i].name);
    }
    sql += " FROM left_input l INNER JOIN right_input r ON " + expression_sql(logical.join_condition);
    if (logical.filter) sql += " WHERE " + expression_sql(logical.filter);
    PlanStage join{2, TaskOperation::JoinProject, logical.relations[0].definition.schema,
                   logical.output_schema, sql, {}};
    join.right_input_schema = logical.relations[1].definition.schema;
    for (uint32_t partition = 0; partition < partitions; ++partition) {
        PlanTask task{partition, {}, partition, 0};
        for (const auto &map : plan.stages[0].tasks) {
            if (strategy == JoinStrategy::BroadcastRight && map.output_partition != partition) continue;
            task.inputs.push_back({{}, ProducerPartition{0, map.id, partition}});
            ++task.left_input_count;
        }
        if (!task.left_input_count) continue;
        for (const auto &map : plan.stages[1].tasks)
            task.inputs.push_back({{}, ProducerPartition{1, map.id, strategy == JoinStrategy::BroadcastRight ? 0 : partition}});
        join.tasks.push_back(std::move(task));
    }
    plan.stages.push_back(std::move(join));
    attach_snapshots(plan);
    validate_plan(plan);
    return plan;
}
} // namespace cspark
