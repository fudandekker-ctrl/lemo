// Spark 4.0.1 execution/datasources/SchemaPruning.scala; Apache-2.0.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"

namespace lemo::execution::datasources {

class SchemaPruning final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs {
        std::string name;
    };
    friend struct catalyst::NodeFactory<SchemaPruning>;
    static GCArgs prepare(PlanningOwnerAccess &) {
        return {"org.apache.spark.sql.execution.datasources.SchemaPruning"};
    }
public:
    SchemaPruning(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
};

} // namespace lemo::execution::datasources
