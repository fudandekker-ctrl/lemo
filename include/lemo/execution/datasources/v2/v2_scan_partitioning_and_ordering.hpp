// Spark 4.0.1 V2ScanPartitioningAndOrdering.scala.
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"

namespace lemo::execution::datasources::v2 {

// Reported connector metadata is annotated on LP. Physical storage-partition
// execution remains subject to BatchScanExec's independent backend qualification.
class V2ScanPartitioningAndOrdering final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs {
        std::string name;
    };
    friend struct catalyst::NodeFactory<V2ScanPartitioningAndOrdering>;
    static GCArgs prepare(PlanningOwnerAccess &) {
        return {"org.apache.spark.sql.execution.datasources.v2.V2ScanPartitioningAndOrdering"};
    }
public:
    V2ScanPartitioningAndOrdering(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
};

} // namespace lemo::execution::datasources::v2
