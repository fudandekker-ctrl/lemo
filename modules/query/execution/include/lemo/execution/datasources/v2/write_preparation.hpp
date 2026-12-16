// Spark 4.0.1 file-write adaptation, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
// File-output preparation within the batch OLAP write boundary.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::execution::datasources::v2 {
class WritePreparation final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs { std::string name; };
    friend struct catalyst::NodeFactory<WritePreparation>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {"lemo.query.WritePreparation"}; }
public:
    WritePreparation(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
};
}
