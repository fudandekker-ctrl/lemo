#include "bound_aggregation.hpp"
#include "cspark/storage.hpp"
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok, const std::string &message) {
    if (!ok) throw std::invalid_argument("bound aggregation: " + message);
}
bool integer(const DataType &t) { return t == DataType{} || t == DataType{TypeKind::Integer}; }
bool basic(const DataType &t) {
    return integer(t) || t == DataType{TypeKind::Varchar} || t == DataType{TypeKind::Date} || t == DataType{TypeKind::Boolean};
}
bool count(const PlanAggregate &a) {
    return a.function == BoundAggregateFunction::Count || a.function == BoundAggregateFunction::CountStar;
}
Schema result_schema(const BoundPlanNode &node) {
    Schema result;
    if (node.group) result.push_back(node.group->field);
    for (const auto &a : node.aggregates) result.push_back(a.field);
    return result;
}
std::string check_sums(const std::string &sql, const Schema &schema, const std::vector<std::string> &sums) {
    std::string result = "SELECT ";
    const auto limit = "CAST('" + std::string(38, '9') + "' AS DECIMAL(38,0))";
    for (size_t i = 0; i < schema.size(); ++i) {
        if (i) result += ", ";
        const auto name = sql_identifier(schema[i].name);
        bool sum = false;
        for (const auto &column : sums) if (column == schema[i].name) sum = true;
        result += sum ? "CASE WHEN " + name + " > " + limit + " OR " + name + " < -" + limit +
            " THEN error('SUM exceeds DECIMAL(38,0)') ELSE " + name + " END AS " + name : name;
    }
    return result + " FROM (" + sql + ") checked";
}
}
const char *bound_aggregate_name(BoundAggregateFunction function) {
    switch (function) {
    case BoundAggregateFunction::Sum:return "sum";
    case BoundAggregateFunction::Count:return "count";
    case BoundAggregateFunction::CountStar:return "count_star";
    case BoundAggregateFunction::Min:return "min";
    case BoundAggregateFunction::Max:return "max";
    }
    throw std::invalid_argument("bound aggregation: unknown function");
}
void validate_bound_aggregation(const BoundPlanNode &node, const Schema &source) {
    require(node.aggregates.size() <= 10000 && !node.aggregates.empty(), "aggregate count");
    if (node.group) {
        require(node.group->expression.kind == BoundExprKind::Column, "group requires source column");
        const auto expression = bind_bound_expression(node.group->expression, source);
        require(basic(expression->type) && node.group->field.type == expression->type &&
            node.group->field.nullable == expression->nullable, "group type/nullability mismatch");
    }
    for (const auto &a : node.aggregates) {
        bound_aggregate_name(a.function);
        require(bool(a.argument) == (a.function != BoundAggregateFunction::CountStar), "aggregate arity");
        DataType type{TypeKind::BigInt};
        if (a.argument) {
            require(a.argument->kind == BoundExprKind::Column, "aggregate requires source column");
            type = bind_bound_expression(*a.argument, source)->type;
            require(basic(type) || (a.function == BoundAggregateFunction::Sum && type.kind == TypeKind::Decimal && type.scale == 0), "aggregate argument type");
        }
        if (a.function == BoundAggregateFunction::Sum) {
            require(integer(type) || (type.kind == TypeKind::Decimal && type.scale == 0), "SUM requires integer or scale-zero decimal"); type = {TypeKind::Decimal, 38, 0};
        } else if (count(a)) type = {};
        else require(type.kind != TypeKind::Boolean, "boolean MIN/MAX unsupported");
        require(a.field.type == type && a.field.nullable == !count(a), "aggregate result type/nullability mismatch");
    }
    const auto schema = result_schema(node); validate_schema(schema);
    if (node.having)
        require(bind_bound_expression(*node.having, schema)->type == DataType{TypeKind::Boolean}, "HAVING requires BOOLEAN");
    require(!node.outputs.empty() && node.outputs.size() <= 10000, "output count");
    Schema output;
    for (const auto &o : node.outputs) {
        require(o.expression.kind == BoundExprKind::Column, "output requires aggregate result column");
        const auto expression = bind_bound_expression(o.expression, schema);
        require(o.field.type == expression->type && o.field.nullable == expression->nullable, "output type/nullability mismatch");
        output.push_back(o.field);
    }
    validate_schema(output);
}
ExecutionPlan lower_bound_aggregation(const BoundPlan &p, const TableDefinition &source, uint32_t partitions) {
    require(partitions > 0 && partitions <= 10000, "partition count");
    const auto &node = p.nodes.back();
    const bool grouped = bool(node.group);
    const auto schema = result_schema(node);
    Schema intermediate{{1, "__group", grouped ? node.group->field.type : DataType{},
                         grouped ? node.group->field.nullable : true}};
    std::string partial = "SELECT " + (grouped ? expression_sql(bind_bound_expression(node.group->expression, p.source_schema)) : "NULL::BIGINT") + " AS __group";
    std::string merged = "SELECT ";
    if (grouped) merged += "__group AS " + sql_identifier(node.group->field.name) + ", ";
    std::vector<std::string> partial_sums, merged_sums;
    for (size_t i = 0; i < node.aggregates.size(); ++i) {
        const auto &a = node.aggregates[i];
        const auto state = "__state" + std::to_string(i);
        const auto argument = a.argument ? expression_sql(bind_bound_expression(*a.argument, p.source_schema)) : "*";
        const auto function = count(a) ? "COUNT" : a.function == BoundAggregateFunction::Sum ? "SUM" :
            a.function == BoundAggregateFunction::Min ? "MIN" : "MAX";
        const auto type = count(a) ? DataType{TypeKind::Decimal, 38, 0} : a.field.type;
        intermediate.push_back({static_cast<uint32_t>(i + 2), state, type, !count(a)});
        partial += ", CAST(" + std::string(function) + "(" + argument + ") AS " + type_sql(type) + ") AS " + sql_identifier(state);
        if (i) merged += ", ";
        std::string final = std::string(count(a) || a.function == BoundAggregateFunction::Sum ? "SUM" : function) + "(" + sql_identifier(state) + ")";
        if (count(a)) final = "CAST(COALESCE(" + final + ", 0) AS BIGINT)";
        merged += final + " AS " + sql_identifier(a.field.name);
        if (a.function == BoundAggregateFunction::Sum) {
            partial_sums.push_back(state); merged_sums.push_back(a.field.name);
        }
    }
    partial += " FROM input s";
    if (p.nodes.size() == 3) partial += " WHERE " + expression_sql(bind_bound_expression(*p.nodes[1].predicate, p.source_schema));
    if (grouped) partial += " GROUP BY " + expression_sql(bind_bound_expression(node.group->expression, p.source_schema));
    merged += " FROM input";
    if (grouped) merged += " GROUP BY __group";
    partial = check_sums(partial, intermediate, partial_sums);
    merged = check_sums(merged, schema, merged_sums);
    std::string final = "SELECT "; Schema output;
    for (size_t i = 0; i < node.outputs.size(); ++i) {
        if (i) final += ", ";
        final += expression_sql(bind_bound_expression(node.outputs[i].expression, schema)) + " AS " + sql_identifier(node.outputs[i].field.name);
        output.push_back(node.outputs[i].field);
    }
    final += " FROM input s";
    if (node.having) final += " WHERE " + expression_sql(bind_bound_expression(*node.having, schema));
    PlanStage maps{0, grouped ? TaskOperation::HashProject : TaskOperation::ScanProject,
                   p.source_schema, intermediate, partial, {}, grouped ? "__group" : ""};
    std::vector<PlanInput> inputs;
    for (const auto &file : source.files) inputs.push_back({std::filesystem::absolute(file).lexically_normal(), {}});
    for (const auto &uri : source.object_uris) { validate_object_uri(uri); inputs.push_back({{}, {}, uri}); }
    if (source.empty_source) {
        require(inputs.empty(), "empty source carries files"); inputs.push_back({{}, {}, {}, true});
    }
    require(!inputs.empty() && (source.files.empty() || source.object_uris.empty()), "invalid source files");
    for (size_t i = 0; i < inputs.size(); ++i) maps.tasks.push_back({static_cast<uint32_t>(i), {inputs[i]}, 0, 0});
    PlanStage reduce{1, TaskOperation::ScanProject, intermediate, schema, merged, {}};
    for (uint32_t partition = 0; partition < (grouped ? partitions : 1); ++partition) {
        PlanTask task{partition, {}, partition, 0};
        for (const auto &map : maps.tasks) task.inputs.push_back({{}, ProducerPartition{0, map.id, partition}});
        reduce.tasks.push_back(std::move(task));
    }
    ExecutionPlan plan;
    plan.partition_count = partitions; plan.result_stage = 2;
    plan.partition_rule = grouped ? PartitionRule::DuckDBHash : PartitionRule::FileRoundRobin;
    if (source.snapshot) plan.snapshots.push_back(*source.snapshot);
    // Publish every checked aggregate before HAVING/projection can discard a
    // column or row; optimizer pushdown must not hide an overflow.
    PlanStage project{2, TaskOperation::ScanProject, schema, output, final, {}};
    for (const auto &task : reduce.tasks)
        project.tasks.push_back({task.id, {{{}, ProducerPartition{1, task.id, task.output_partition}}}, task.output_partition, 0});
    plan.stages = {std::move(maps), std::move(reduce), std::move(project)};
    validate_plan(plan); return plan;
}
} // namespace cspark
