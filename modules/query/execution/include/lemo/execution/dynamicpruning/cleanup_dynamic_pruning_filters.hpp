// Spark 4.0.1 CleanupDynamicPruningFilters.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
namespace lemo::execution::dynamicpruning {
class CleanupDynamicPruningFilters final : public catalyst::Rule<catalyst::LogicalPlan>,
        public catalyst::PredicateHelper {
    struct GCArgs {};
    friend struct catalyst::NodeFactory<CleanupDynamicPruningFilters>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    CleanupDynamicPruningFilters(PlanningOwnerAccess &access, GCArgs &&) noexcept
        : Rule(access, "org.apache.spark.sql.execution.dynamicpruning.CleanupDynamicPruningFilters") {}
    Ptr apply(const Ptr &) const override;
private:
    static Ptr remove_unnecessary_dynamic_pruning_subquery(Ptr);
};
}
