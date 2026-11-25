// Spark 4.0.1 V2ExpressionUtils.scala, resolved connector conversion subset.
// Apache-2.0; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/connector/expressions/expression.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/catalog/function_catalog.hpp"
#include "lemo/catalyst/expressions/sort_order.hpp"
namespace lemo::execution::datasources::v2 {
class V2ExpressionUtils {
public:
    using Catalog = PlanningBorrow<const catalyst::FunctionCatalog>;
    using References = std::vector<PlanningBorrow<const catalyst::connector::NamedReference>>;
    using Ordering = std::vector<PlanningBorrow<const catalyst::connector::SortOrder>>;
    static PlanningBorrow<const catalyst::NamedExpression> resolve_ref(const catalyst::connector::NamedReference &, catalyst::LogicalPlan::Ptr);
    static std::vector<PlanningBorrow<const catalyst::NamedExpression>> resolve_refs(const References &, catalyst::LogicalPlan::Ptr);
    static catalyst::Expression::Ptr to_catalyst(catalyst::connector::Expression::Ptr, catalyst::LogicalPlan::Ptr, Catalog = {});
    static catalyst::Expression::Ptr to_catalyst_opt(catalyst::connector::Expression::Ptr, catalyst::LogicalPlan::Ptr, Catalog = {});
    static catalyst::SortOrder::Ordering to_catalyst_ordering(const Ordering &, catalyst::LogicalPlan::Ptr, Catalog = {});
};
} // namespace lemo::execution::datasources::v2
