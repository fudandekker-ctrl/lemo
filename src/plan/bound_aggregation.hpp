#pragma once
#include "cspark/plan/bound_plan.hpp"
namespace cspark {
Expression bind_bound_expression(const PlanExpression &expression, const Schema &schema);
void validate_bound_aggregation(const BoundPlanNode &node, const Schema &source);
ExecutionPlan lower_bound_aggregation(const BoundPlan &plan, const TableDefinition &source, uint32_t partitions);
const char *bound_aggregate_name(BoundAggregateFunction function);
}
