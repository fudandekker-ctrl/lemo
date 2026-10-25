#include "cspark/plan/bound_semantics.hpp"
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok, const std::string &message) {
    if (!ok) throw std::invalid_argument("bound aggregation: " + message);
}
bool integer(const DataType &t) { return t == DataType{} || t == DataType{TypeKind::SmallInt} || t == DataType{TypeKind::Integer}; }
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
} // namespace cspark
