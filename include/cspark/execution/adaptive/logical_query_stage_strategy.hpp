// C++ adaptation of Spark 4.0.1 LogicalQueryStageStrategy.scala:33-60,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "cspark/execution/spark_strategies.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
namespace cspark::execution::adaptive {
class LogicalQueryStageStrategy final : public SparkStrategy {
    using Defaults = catalyst::ExtractEquiJoinKeys::DefaultLiteralFactory;
    using StoredDefaults = catalyst::FieldCodec<Defaults>::Stored;
    using GCArgs = std::tuple<StoredDefaults, bool, int32_t>;
    friend struct catalyst::NodeFactory<LogicalQueryStageStrategy>;
    static GCArgs prepare(PlanningOwnerAccess &access, Defaults defaults = {}, JoinSelectionConfig config = {}) {
        return {catalyst::FieldCodec<Defaults>::store(access, defaults), config.join_selection.optimize_null_aware_anti_join,
            config.broadcast_hash_join.output_partitioning_expand_limit};
    }
public:
    LogicalQueryStageStrategy(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkStrategy(access), fields_(std::move(args)) {}
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
    void Trace(cppgc::Visitor *visitor) const override { SparkStrategy::Trace(visitor); fields_.Trace(visitor); }
private:
    Defaults defaults() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredDefaults>::read(access, fields_.get<0>()); }
    catalyst::PlanningFields<StoredDefaults, bool, int32_t> fields_;
};
} // namespace cspark::execution::adaptive
