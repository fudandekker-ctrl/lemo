#pragma once
#include "cspark/plan/bound_semantics.hpp"
#include "legacy_planning_api.hpp"
namespace cspark::test {
// Translate the small linear fixtures used by service-lifecycle tests. This is
// test data construction, never a production fallback or a SQL compiler.
inline NativeQuery native_query_fixture(const BoundPlan &legacy) {
    if (legacy.native_query) return legacy;
    if (legacy.graph || legacy.relational || legacy.nodes.empty())
        throw std::invalid_argument("unsupported historical service fixture");
    NativeQuery query; query.native_query = true; query.native_query_version = 13;
    query.relational = LogicalPlan{};
    TableDefinition source; source.schema = legacy.source_schema; source.snapshot = legacy.snapshot;
    query.relational->relations.push_back({1, legacy.source_name, "s", source});
    NativeQueryBlock block;
    block.inputs.push_back({1, 0, "s", source.schema});
    block.joins.push_back({1, 0, 0, NativeJoinKind::Inner, {}}); block.join_root = 1;
    for (const auto &node : legacy.nodes) if (node.kind == BoundNodeKind::Filter)
        block.filter = bind_bound_expression(*node.predicate, source.schema);
    const auto &output = legacy.nodes.back();
    block.aggregation = output.kind == BoundNodeKind::Aggregate || output.kind == BoundNodeKind::AggregateSet;
    for (const auto &column : output.outputs) {
        Expression expression;
        if (block.aggregation) {
            const auto argument = bind_bound_expression(column.expression, source.schema);
            block.aggregates.push_back({"sum", column.field.type, {argument}});
            BoundExpression reference{ExpressionKind::Scalar, column.field.type, column.field.nullable};
            reference.name = "__cspark_native_aggregate"; reference.integer = block.aggregates.size();
            expression = std::make_shared<const BoundExpression>(std::move(reference));
        } else expression = bind_bound_expression(column.expression, source.schema);
        block.output_schema.push_back(column.field);
        block.projections.push_back({column.field.name, expression});
    }
    query.relational->output_schema = block.output_schema;
    query.native_blocks.push_back(std::move(block)); query.native_root = 1;
    validate_native_query(query);
    return query;
}
inline BoundPlan legacy_query_fixture(const NativeQuery &query) {
    validate_native_query(query);
    if (query.native_blocks.size() != 1 || !query.relational || query.relational->relations.size() != 1)
        throw std::invalid_argument("service fixture requires one native SELECT");
    const auto &source = query.relational->relations.front();
    auto plan = legacy_source_binding(source.table, source.definition);
    const auto &block = query.native_blocks.front();
    auto &output = plan.nodes.back(); output.outputs.clear();
    output.kind = block.aggregation ? BoundNodeKind::Aggregate : BoundNodeKind::Project;
    for (size_t i = 0; i < block.projections.size(); ++i) {
        const auto expression = block.aggregation ? block.aggregates.at(i).arguments.at(0) : block.projections[i].expression;
        if (expression->kind != ExpressionKind::Column)
            throw std::invalid_argument("service fixture requires column arguments");
        PlanExpression column; column.field_id = expression->column_id; column.type = expression->type;
        output.outputs.push_back({block.output_schema.at(i), column});
    }
    return plan;
}
inline NativeQuery decode_service_query_fixture(const std::string &wire) {
    if (wire.rfind("CSPARK_NATIVE_QUERY", 0) == 0) return decode_native_query(wire);
    return native_query_fixture(decode_bound_plan(wire));
}
} // namespace cspark::test
namespace cspark {
inline ExecutionPlan lower_bound_plan(const NativeQuery &query, const TableCatalog &tables, uint32_t partitions = 2) {
    return lower_bound_plan(test::legacy_query_fixture(query), tables, partitions);
}
}
