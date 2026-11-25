// Spark 4.0.1 V2ExpressionUtils.scala:resolveRef(s), fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/connector/expressions/expression.hpp"
namespace lemo::catalyst {
using ConnectorReferences = std::vector<PlanningBorrow<const connector::NamedReference>>;
PlanningBorrow<const NamedExpression> resolve_connector_reference(const connector::NamedReference &, LogicalPlan::Ptr);
std::vector<PlanningBorrow<const NamedExpression>> resolve_connector_references(const ConnectorReferences &, LogicalPlan::Ptr);
}
