#include "cspark/logical.hpp"
#include "cspark/storage.hpp"
#include <algorithm>
#include <functional>
#include <set>
#include <sstream>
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
bool same_column(const Expression &a, const Expression &b) {
    return a && b && a->kind == ExpressionKind::Column && b->kind == ExpressionKind::Column &&
        a->relation_id == b->relation_id && a->column_id == b->column_id;
}
}
void validate_logical_plan(const LogicalPlan &plan) {
    require(plan.relations.size() == 1 || plan.relations.size() == 2, "unsupported source count");
    std::set<uint32_t> ids;
    std::set<std::string> aliases;
    for (const auto &relation : plan.relations) {
        require(relation.id && ids.insert(relation.id).second && !relation.alias.empty() &&
                aliases.insert(relation.alias).second && (!relation.definition.files.empty() || !relation.definition.object_uris.empty() || relation.definition.empty_source), "invalid relation");
        validate_schema(relation.definition.schema);
        require(!relation.definition.empty_source || (relation.definition.files.empty() && relation.definition.object_uris.empty()),
                "empty relation cannot carry files");
        require(relation.definition.files.empty() || relation.definition.object_uris.empty(), "mixed local/object table sources");
    }
    std::function<void(const Expression &, unsigned)> check = [&](const Expression &e, unsigned depth) {
        require(e && depth < 128, "missing/deep expression");
        type_sql(e->type);
        if (e->kind == ExpressionKind::Column) {
            auto relation = std::find_if(plan.relations.begin(), plan.relations.end(), [&](const auto &r) { return r.id == e->relation_id; });
            require(relation != plan.relations.end(), "unknown bound relation");
            const auto &field = find_column(relation->definition.schema, e->name);
            require(field.id == e->column_id && field.type == e->type && field.nullable == e->nullable, "stale column binding");
            const auto qualifier = plan.relations.size() == 1 ? "s" : (relation == plan.relations.begin() ? "l" : "r");
            require(e->qualifier == qualifier, "wrong physical relation qualifier");
        }
        for (const auto &child : e->children) check(child, depth + 1);
    };
    require(bool(plan.join_condition) == (plan.relations.size() == 2), "missing/unexpected join");
    if (plan.join_condition) {
        check(plan.join_condition, 0);
        require(plan.join_condition->kind == ExpressionKind::Compare && plan.join_condition->name == "=" &&
                plan.join_condition->children.size() == 2, "join requires equality");
        const auto &left = plan.join_condition->children[0], &right = plan.join_condition->children[1];
        require(left->kind == ExpressionKind::Column && right->kind == ExpressionKind::Column &&
                left->relation_id != right->relation_id && left->type == right->type, "join key mismatch");
    }
    if (plan.filter) { check(plan.filter, 0); require(plan.filter->type == DataType{TypeKind::Boolean}, "filter must be BOOLEAN"); }
    if (plan.group_key) { check(plan.group_key, 0); require(plan.group_key->kind == ExpressionKind::Column, "group key must be a column"); }
    require(!plan.projections.empty() && plan.projections.size() == plan.output_schema.size(), "output width mismatch");
    validate_schema(plan.output_schema);
    size_t aggregates = 0;
    for (size_t i = 0; i < plan.projections.size(); ++i) {
        const auto &projection = plan.projections[i];
        if (projection.expression) check(projection.expression, 0);
        DataType type{};
        bool nullable = true;
        if (projection.aggregate == AggregateFunction::None) {
            require(projection.expression && projection.expression->kind == ExpressionKind::Column, "projection requires a column");
            type = projection.expression->type; nullable = projection.expression->nullable;
        } else {
            ++aggregates;
            if (projection.aggregate == AggregateFunction::Sum) {
                require(bool(projection.expression), "SUM requires argument");
                type = sum_type(projection.expression->type);
            } else {
                require(projection.aggregate == AggregateFunction::Count, "unknown aggregate");
                nullable = false;
            }
        }
        const auto &output = plan.output_schema[i];
        require(output.name == projection.name && output.type == type && output.nullable == nullable, "output binding mismatch");
    }
    require(aggregates <= 1 && !(aggregates && plan.join_condition) && (!plan.group_key || aggregates), "unsupported aggregation shape");
    if (aggregates) for (const auto &projection : plan.projections)
        if (projection.aggregate == AggregateFunction::None)
            require(same_column(projection.expression, plan.group_key), "ungrouped projection");
}
std::string describe_logical_plan(const LogicalPlan &plan) {
    validate_logical_plan(plan);
    std::ostringstream out;
    out << "LOGICAL SELECT\n";
    for (const auto &relation : plan.relations)
        out << "scan relation=" << relation.id << " table=" << sql_identifier(relation.table) << " alias=" << sql_identifier(relation.alias)
            << " schema=" << describe_schema(relation.definition.schema) << '\n';
    for (const auto &relation : plan.relations) if (relation.definition.statistics)
        out << "scan_statistics relation=" << relation.id << " rows=" << relation.definition.statistics->rows
            << " stored_bytes=" << relation.definition.statistics->data_bytes << '\n';
    if (plan.join_condition) out << "inner_join " << expression_sql(plan.join_condition) << '\n';
    if (plan.filter) out << "filter " << expression_sql(plan.filter) << '\n';
    if (plan.group_key) out << "group " << expression_sql(plan.group_key) << '\n';
    for (const auto &projection : plan.projections) {
        out << "project " << sql_identifier(projection.name) << " = ";
        const auto expression = projection.expression ? expression_sql(projection.expression) : "*";
        if (projection.aggregate == AggregateFunction::None) out << expression;
        else out << (projection.aggregate == AggregateFunction::Sum ? "SUM(" : "COUNT(") << expression << ')';
        out << '\n';
    }
    out << "output " << describe_schema(plan.output_schema) << '\n';
    return out.str();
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
        PlanStage stage{0, TaskOperation::ScanProject, source.schema, logical.output_schema, sql, {}};
        const auto inputs = sources(source);
        for (size_t i = 0; i < inputs.size(); ++i)
            stage.tasks.push_back({static_cast<uint32_t>(i), {inputs[i]}, 0, 0});
        plan.stages.push_back(std::move(stage));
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
        PlanStage maps{0, TaskOperation::HashProject, source.schema, intermediate, sql, {}, "__key"};
        const auto inputs = sources(source);
        for (size_t i = 0; i < inputs.size(); ++i)
            maps.tasks.push_back({static_cast<uint32_t>(i), {inputs[i]}, 0, 0});
        sql = "SELECT ";
        for (size_t i = 0; i < logical.projections.size(); ++i) {
            if (i) sql += ", ";
            const auto &projection = logical.projections[i];
            sql += (projection.aggregate == AggregateFunction::None ? std::string("__key") :
                    (count ? "CAST(SUM(__value) AS BIGINT)" : "SUM(__value)")) +
                " AS " + sql_identifier(projection.name);
        }
        sql += " FROM input GROUP BY __key";
        PlanStage reduce{1, TaskOperation::ScanProject, intermediate, logical.output_schema, sql, {}};
        for (uint32_t partition = 0; partition < partitions; ++partition) {
            PlanTask task{partition, {}, partition, 0};
            for (const auto &map : maps.tasks) task.inputs.push_back({{}, ProducerPartition{0, map.id, partition}});
            reduce.tasks.push_back(std::move(task));
        }
        plan.stages = {std::move(maps), std::move(reduce)};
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
