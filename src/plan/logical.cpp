#include "cspark/plan/logical.hpp"
#include "cspark/protocol/local_plan.hpp"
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
    std::vector<const Schema *> inputs;
    for (const auto &relation : plan.relations) inputs.push_back(&relation.definition.schema);
    std::function<Expression(const Expression &, unsigned)> bind = [&](const Expression &e, unsigned depth) -> Expression {
        require(e && depth < 64, "missing/deep expression");
        type_sql(e->type);
        BoundExpression local = *e;
        if (e->kind == ExpressionKind::Column) {
            auto relation = std::find_if(plan.relations.begin(), plan.relations.end(), [&](const auto &r) { return r.id == e->relation_id; });
            require(relation != plan.relations.end(), "unknown bound relation");
            const auto &field = find_column(relation->definition.schema, e->name);
            require(field.id == e->column_id && field.type == e->type && field.nullable == e->nullable, "stale column binding");
            const auto qualifier = plan.relations.size() == 1 ? "s" : (relation == plan.relations.begin() ? "l" : "r");
            require(e->qualifier == qualifier, "wrong physical relation qualifier");
            local.relation_id = static_cast<uint32_t>(relation - plan.relations.begin());
            local.qualifier.clear();
        }
        local.children.clear();
        for (const auto &child : e->children) local.children.push_back(bind(child, depth + 1));
        return std::make_shared<const BoundExpression>(std::move(local));
    };
    const auto check = [&](const Expression &e) {
        validate_local_expression(bind(e, 0), inputs);
    };
    require(bool(plan.join_condition) == (plan.relations.size() == 2), "missing/unexpected join");
    if (plan.join_condition) {
        check(plan.join_condition);
        require(plan.join_condition->kind == ExpressionKind::Compare && plan.join_condition->name == "=" &&
                plan.join_condition->children.size() == 2, "join requires equality");
        const auto &left = plan.join_condition->children[0], &right = plan.join_condition->children[1];
        require(left->kind == ExpressionKind::Column && right->kind == ExpressionKind::Column &&
                left->relation_id != right->relation_id && left->type == right->type, "join key mismatch");
    }
    if (plan.filter) { check(plan.filter); require(plan.filter->type == DataType{TypeKind::Boolean}, "filter must be BOOLEAN"); }
    if (plan.group_key) { check(plan.group_key); require(plan.group_key->kind == ExpressionKind::Column, "group key must be a column"); }
    require(!plan.projections.empty() && plan.projections.size() == plan.output_schema.size(), "output width mismatch");
    validate_schema(plan.output_schema);
    size_t aggregates = 0;
    for (size_t i = 0; i < plan.projections.size(); ++i) {
        const auto &projection = plan.projections[i];
        if (projection.expression) check(projection.expression);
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
            } else if (projection.aggregate == AggregateFunction::Count) {
                nullable = false;
            } else {
                require((projection.aggregate == AggregateFunction::Min || projection.aggregate == AggregateFunction::Max) && projection.expression,
                    "unknown aggregate or missing argument");
                type = projection.expression->type;
                require(type.kind == TypeKind::SmallInt || type.kind == TypeKind::Integer || type.kind == TypeKind::BigInt || type.kind == TypeKind::Date || type.kind == TypeKind::Varchar,
                    "MIN/MAX input type");
            }
        }
        const auto &output = plan.output_schema[i];
        require(output.name == projection.name && output.type == type && output.nullable == nullable, "output binding mismatch");
    }
    require(aggregates <= 10000 && (!plan.group_key || aggregates), "unsupported aggregation shape");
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
        out << "scan_statistics relation=" << relation.id << " rows=" << (relation.definition.statistics->rows_known?std::to_string(relation.definition.statistics->rows):"unknown")
            << " stored_bytes=" << (relation.definition.statistics->data_bytes_known?std::to_string(relation.definition.statistics->data_bytes):"unknown") << '\n';
    if (plan.join_condition) out << "inner_join " << expression_sql(plan.join_condition) << '\n';
    if (plan.filter) out << "filter " << expression_sql(plan.filter) << '\n';
    if (plan.group_key) out << "group " << expression_sql(plan.group_key) << '\n';
    for (const auto &projection : plan.projections) {
        out << "project " << sql_identifier(projection.name) << " = ";
        const auto expression = projection.expression ? expression_sql(projection.expression) : "*";
        if (projection.aggregate == AggregateFunction::None) out << expression;
        else out << (projection.aggregate == AggregateFunction::Sum ? "SUM(" : projection.aggregate == AggregateFunction::Count ? "COUNT(" :
            projection.aggregate == AggregateFunction::Min ? "MIN(" : "MAX(") << expression << ')';
        out << '\n';
    }
    out << "output " << describe_schema(plan.output_schema) << '\n';
    return out.str();
}
} // namespace cspark
