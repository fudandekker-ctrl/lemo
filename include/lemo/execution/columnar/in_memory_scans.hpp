// Licensed under the Apache License, Version 2.0.
// SparkStrategies.scala:695-704, Spark 4.0.1,
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/catalyst/planning/operation_patterns.hpp"

namespace lemo::execution::columnar {
class InMemoryScans final : public SparkStrategy {
    struct GCArgs { std::tuple<cppgc::Member<const catalyst::PhysicalOperation>> fields; };
    friend struct catalyst::NodeFactory<InMemoryScans>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::CollapseProjectOptions options = {}) {
        const auto operation = catalyst::NodeFactory<catalyst::PhysicalOperation>::make(access, std::move(options));
        return {{access.member(operation)}};
    }
public:
    InMemoryScans(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkStrategy(access), fields_(std::move(args.fields)) {}
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
    void Trace(cppgc::Visitor *visitor) const override { SparkStrategy::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningBorrow<const catalyst::PhysicalOperation> operation() const {
        return catalyst::CurrentAccess::get().local(fields_.get<0>());
    }
    catalyst::PlanningFields<cppgc::Member<const catalyst::PhysicalOperation>> fields_;
};
} // namespace lemo::execution::columnar
