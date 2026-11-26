// Spark 4.0.1 PruneFileSourcePartitions.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Licensed under Apache 2.0.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/planning/operation_patterns.hpp"

namespace lemo::execution::datasources {
class PruneFileSourcePartitions final : public catalyst::Rule<catalyst::LogicalPlan> {
    using Stats = typename catalyst::FieldCodec<catalyst::StatisticsOptions>::Stored;
    struct GCArgs {
        cppgc::Member<const catalyst::PhysicalOperation> operation;
        Stats statistics;
    };
    friend struct catalyst::NodeFactory<PruneFileSourcePartitions>;
    static GCArgs prepare(PlanningOwnerAccess &, catalyst::CollapseProjectOptions = {},
        catalyst::StatisticsOptions = {});
public:
    PruneFileSourcePartitions(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "org.apache.spark.sql.execution.datasources.PruneFileSourcePartitions"),
          operation_(args.operation), statistics_(std::move(args.statistics)) {}
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *visitor) const override {
        Rule::Trace(visitor);
        visitor->Trace(operation_);
        catalyst::PlanningFieldTraits<Stats>::trace(visitor, statistics_);
    }
private:
    cppgc::Member<const catalyst::PhysicalOperation> operation_;
    Stats statistics_;
};
} // namespace lemo::execution::datasources
