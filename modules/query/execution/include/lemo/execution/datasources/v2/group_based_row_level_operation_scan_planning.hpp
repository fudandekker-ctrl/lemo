// Spark 4.0.1 GroupBasedRowLevelOperationScanPlanning.scala; fixed 29434ea, Apache 2.0.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/planning/operation_patterns.hpp"
#include "lemo/execution/datasources/v2/push_down_utils.hpp"

namespace lemo::execution::datasources::v2 {
class GroupBasedRowLevelOperationScanPlanning final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs {
        cppgc::Member<const catalyst::PhysicalOperation> operation;
    };
    friend struct catalyst::NodeFactory<GroupBasedRowLevelOperationScanPlanning>;
    static GCArgs prepare(PlanningOwnerAccess &, catalyst::CollapseProjectOptions = {});
public:
    GroupBasedRowLevelOperationScanPlanning(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "org.apache.spark.sql.execution.datasources.v2.GroupBasedRowLevelOperationScanPlanning"),
          operation_(args.operation) {}
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *visitor) const override {
        Rule::Trace(visitor);
        visitor->Trace(operation_);
    }
private:
    cppgc::Member<const catalyst::PhysicalOperation> operation_;
};
} // namespace lemo::execution::datasources::v2
