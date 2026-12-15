// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
// Unified write preparation adapts V2Writes.scala and the file preparation
// from V1Writes.scala. File layout requirements remain internal. Streaming producers
// remain outside the existing batch OLAP qualification; no streaming-to-batch fallback.
#pragma once
#include "lemo/execution/datasources/v2/distribution_and_ordering_utils.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
namespace lemo::execution::datasources::v2 {
class WritePreparation final : public catalyst::Rule<catalyst::LogicalPlan>, public catalyst::PredicateHelper {
    struct GCArgs { std::string name; cppgc::Member<const DistributionAndOrderingResolution> resolution; };
    friend struct catalyst::NodeFactory<WritePreparation>;
    static GCArgs prepare(PlanningOwnerAccess &access, DistributionAndOrderingResolution::Ptr resolution = {}) {
        return {"lemo.query.WritePreparation", access.member(resolution)};
    }
public:
    WritePreparation(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Rule(access, std::move(args.name)), resolution_(args.resolution) {}
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *visitor) const override { Rule::Trace(visitor); visitor->Trace(resolution_); }
private:
    DistributionAndOrderingResolution::Ptr resolution() const { return catalyst::CurrentAccess::get().local(resolution_); }
    cppgc::Member<const DistributionAndOrderingResolution> resolution_;
};
}
