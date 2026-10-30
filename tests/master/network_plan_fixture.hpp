#pragma once
#include "../legacy_planning_api.hpp"
#include <limits>
#include <algorithm>

namespace network_fixture {
using namespace cspark;
// Explicit test inputs. SQL strings are kept separately, solely as DuckDB oracles.
struct Builder {
    LogicalPlan logical;
    Schema source;
    Builder(const std::string &name, const TableDefinition &table) : source(table.schema) {
        auto definition = TableDefinition({}, source); definition.snapshot = table.snapshot;
        logical.relations.push_back({1, name, "l", definition});
    }
    Expression col(const std::string &name, uint32_t side = 1) const {
        return bind_column(side, side == 1 ? "l" : "r", source, name);
    }
    Expression cmp(const std::string &op, const std::string &name, int64_t value) const {
        return comparison_expression(op, col(name), integer_expression(value));
    }
    void select(const std::string &name, Expression expression, AggregateFunction aggregate = AggregateFunction::None) {
        const auto type = aggregate == AggregateFunction::Count ? DataType{} :
            aggregate == AggregateFunction::Sum ? sum_type(expression->type) : expression->type;
        const bool nullable = aggregate == AggregateFunction::Count ? false :
            aggregate == AggregateFunction::Sum ? true : expression->nullable;
        logical.projections.push_back({name, expression, aggregate});
        logical.output_schema.push_back({static_cast<uint32_t>(logical.output_schema.size()+1), name, type, nullable});
    }
    void count(const std::string &name, Expression argument = {}) { select(name, argument, AggregateFunction::Count); }
    void sum(const std::string &name, const std::string &field) { select(name, col(field), AggregateFunction::Sum); }
    void join() {
        auto right = logical.relations.front(); right.id = 2; right.alias = "r";
        logical.relations.push_back(right);
        logical.join_condition = comparison_expression("=", col("id"), col("id", 2));
    }
    Expression local(const Expression &expression) const {
        auto value = *expression;
        if (value.kind == ExpressionKind::Column) { value.relation_id = 0; value.qualifier.clear(); }
        value.children.clear();
        for (const auto &child : expression->children) value.children.push_back(local(child));
        return std::make_shared<const BoundExpression>(std::move(value));
    }
    BoundPlan finish() {
        BoundPlan plan;
        if (logical.relations.size() == 2) {
            plan.format_version = 3; plan.relational = logical;
        } else {
            plan.format_version = 4; plan.graph = BoundOperatorGraph{};
            auto &bound = *plan.graph; bound.sources = logical.relations;
            auto &graph = bound.operators; graph.inputs = {{1, source}};
            LocalPlanNode input; input.id = 1; input.input_port = 1; input.schema = source;
            graph.nodes = {input}; uint32_t parent = 1, next = 2;
            if (logical.filter) {
                LocalPlanNode filter; filter.id = next++; filter.kind = LocalNodeKind::Filter;
                filter.children = {parent}; filter.schema = source; filter.predicate = local(logical.filter);
                parent = filter.id; graph.nodes.push_back(filter);
            }
            const bool aggregate = std::any_of(logical.projections.begin(), logical.projections.end(),
                [](const auto &p) { return p.aggregate != AggregateFunction::None; });
            LocalPlanNode output; output.kind = LocalNodeKind::Project; output.schema = logical.output_schema;
            if (aggregate) {
                LocalPlanNode grouped; grouped.id = next++; grouped.kind = LocalNodeKind::Aggregate; grouped.children = {parent};
                if (logical.group_key) {
                    grouped.expressions = {local(logical.group_key)};
                    grouped.schema.push_back({100, "__group", logical.group_key->type, logical.group_key->nullable});
                }
                for (size_t i = 0; i < logical.projections.size(); ++i) {
                    const auto &projection = logical.projections[i]; ColumnField field;
                    if (projection.aggregate == AggregateFunction::None) {
                        field = grouped.schema.front();
                    } else {
                        field = logical.output_schema[i]; field.id = 101 + static_cast<uint32_t>(i);
                        grouped.schema.push_back(field);
                        LocalAggregate value;
                        value.kind = projection.aggregate == AggregateFunction::Sum ? LocalAggregateKind::Sum :
                            projection.expression ? LocalAggregateKind::Count : LocalAggregateKind::CountStar;
                        if (projection.expression) value.argument = local(projection.expression);
                        grouped.aggregates.push_back(value);
                    }
                    output.expressions.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::Column, field.type, field.nullable, 0, field.id, {}, field.name, 0, {}}));
                }
                parent = grouped.id; graph.nodes.push_back(grouped);
            } else {
                for (const auto &p : logical.projections) output.expressions.push_back(local(p.expression));
            }
            output.id = next; output.children = {parent}; graph.nodes.push_back(output); graph.outputs = {{0, output.id, true}};
        }
        validate_bound_plan(plan); return plan;
    }
};
enum class Raw { Rows, QuotedFilter, GroupCount, SumAmount, SumKey, CountAll, EmptyCountAmount,
    SwapFilter, MinimumKey, GroupSumNonNull, CountBeforeGroup, GroupCountAmount, GroupNullKey,
    GroupSum, PositiveAmount };
inline BoundPlan raw(Raw shape, const std::string &name, const TableDefinition &table) {
    Builder b(name, table);
    switch (shape) {
    case Raw::Rows:
        for (const auto &f : table.schema) b.select(f.name, b.col(f.name)); break;
    case Raw::QuotedFilter:
        b.logical.filter=b.cmp(">=","amount",10); b.select("Key",b.col("user_id")); b.select("a\"b",b.col("amount")); break;
    case Raw::GroupCount:
        b.logical.group_key=b.col("user_id"); b.select("user_id",b.col("user_id")); b.count("n"); break;
    case Raw::SumAmount: b.sum("total","amount"); break;
    case Raw::SumKey: b.sum("total","user_id"); break;
    case Raw::CountAll: b.count("n"); break;
    case Raw::EmptyCountAmount:
        b.logical.filter=b.cmp("<","amount",-999); b.count("n",b.col("amount")); break;
    case Raw::SwapFilter:
        b.logical.filter=boolean_expression(ExpressionKind::Or,{
            boolean_expression(ExpressionKind::And,{b.cmp(">=","amount",10),b.cmp("<","user_id",2)}),
            null_test_expression(b.col("amount"),false)});
        b.select("value",b.col("amount")); b.select("key",b.col("user_id")); break;
    case Raw::MinimumKey:
        b.logical.filter=b.cmp("=","user_id",std::numeric_limits<int64_t>::min()); b.select("user_id",b.col("user_id")); break;
    case Raw::GroupSumNonNull:
        b.logical.filter=null_test_expression(b.col("amount"),true);
        b.logical.group_key=b.col("user_id"); b.select("user_id",b.col("user_id")); b.sum("total","amount"); break;
    case Raw::CountBeforeGroup:
        b.logical.group_key=b.col("user_id"); b.count("n"); b.select("user_id",b.col("user_id")); break;
    case Raw::GroupCountAmount:
        b.logical.group_key=b.col("user_id"); b.select("user_id",b.col("user_id")); b.count("n",b.col("amount")); break;
    case Raw::GroupNullKey:
        b.logical.filter=null_test_expression(b.col("user_id"),false);
        b.logical.group_key=b.col("user_id"); b.select("user_id",b.col("user_id")); b.count("n",b.col("user_id")); break;
    case Raw::GroupSum:
        b.logical.group_key=b.col("user_id"); b.select("user_id",b.col("user_id")); b.sum("total","amount"); break;
    case Raw::PositiveAmount:
        b.logical.filter=b.cmp(">","amount",0); b.select("amount",b.col("amount")); break;
    }
    return b.finish();
}
enum class Typed { Full, Pair, EmptyPair, ExplainPair, LabelSum, PriceCount, BooleanCount,
    NullCount, EmptySum, Join, JoinCount, JoinGroupedCount, Id, Label, Price };
inline BoundPlan typed(Typed shape, const std::string &name, const TableDefinition &table) {
    Builder b(name,table);
    const auto filter=[&] { return boolean_expression(ExpressionKind::Or,{
        b.cmp(">=","id",2),null_test_expression(b.col("label"),false)}); };
    switch(shape) {
    case Typed::Full:
        b.logical.filter=filter(); b.select("name",b.col("label")); b.select("price",b.col("price")); b.select("enabled",b.col("enabled")); break;
    case Typed::Pair: case Typed::EmptyPair: case Typed::ExplainPair:
        b.logical.filter=shape==Typed::Pair ? filter() : b.cmp(shape==Typed::EmptyPair?"<":">","id",shape==Typed::EmptyPair?0:1);
        b.select("label",b.col("label")); b.select("price",b.col("price")); break;
    case Typed::LabelSum:
        b.logical.group_key=b.col("label"); b.select("label",b.col("label")); b.sum("total","id"); break;
    case Typed::PriceCount:
        b.logical.group_key=b.col("price"); b.select("price",b.col("price")); b.count("n",b.col("label")); break;
    case Typed::BooleanCount:
        b.logical.group_key=b.col("enabled"); b.select("enabled",b.col("enabled")); b.count("n"); break;
    case Typed::NullCount:
        b.logical.filter=null_test_expression(b.col("label"),false); b.count("n",b.col("label")); break;
    case Typed::EmptySum:
        b.logical.filter=b.cmp("<","id",0); b.sum("total","id"); break;
    case Typed::Join:
        b.join(); b.select("id",b.col("id")); break;
    case Typed::JoinCount: case Typed::JoinGroupedCount:
        b.join();
        if(shape==Typed::JoinGroupedCount) { b.logical.group_key=b.col("id"); b.select("id",b.col("id")); }
        b.count("n",b.col("id",2)); break;
    case Typed::Id: b.select("id",b.col("id")); break;
    case Typed::Label: b.select("label",b.col("label")); break;
    case Typed::Price: b.select("price",b.col("price")); break;
    }
    return b.finish();
}
} // namespace network_fixture
