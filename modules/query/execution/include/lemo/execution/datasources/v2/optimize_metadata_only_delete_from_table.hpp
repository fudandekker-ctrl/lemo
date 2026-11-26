// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
namespace lemo::execution::datasources::v2 {
class OptimizeMetadataOnlyDeleteFromTable final : public catalyst::Rule<catalyst::LogicalPlan>, public catalyst::PredicateHelper {
    struct GCArgs { std::string name; };
    friend struct catalyst::NodeFactory<OptimizeMetadataOnlyDeleteFromTable>;
    static GCArgs prepare(PlanningOwnerAccess &) {
        return {"org.apache.spark.sql.execution.datasources.v2.OptimizeMetadataOnlyDeleteFromTable"};
    }
public:
    OptimizeMetadataOnlyDeleteFromTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
};
}
