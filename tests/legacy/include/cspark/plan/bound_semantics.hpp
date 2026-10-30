#pragma once
#include "cspark/plan/bound_plan.hpp"
namespace cspark {
Expression bind_bound_expression(const PlanExpression &expression, const Schema &schema);
void validate_bound_aggregation(const BoundPlanNode &node, const Schema &source);
const char *bound_aggregate_name(BoundAggregateFunction function);
}
