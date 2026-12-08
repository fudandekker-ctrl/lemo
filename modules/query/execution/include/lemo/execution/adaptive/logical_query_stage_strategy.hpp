// C++ adaptation of Spark 4.0.1 LogicalQueryStageStrategy.scala:33-60,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
namespace lemo::execution::adaptive {
class LogicalQueryStageStrategy final : public SparkStrategy, private catalyst::JoinSelectionHelper {
    using Defaults = catalyst::ExtractEquiJoinKeys::DefaultLiteralFactory;
    using StoredDefaults = catalyst::FieldCodec<Defaults>::Stored;
    using KeySupport = catalyst::JoinSelectionHelper::HashKeySupport;
    using StoredKeySupport = catalyst::FieldCodec<KeySupport>::Stored;
    using GCArgs = std::tuple<StoredDefaults, bool, int32_t, StoredKeySupport>;
    friend struct catalyst::NodeFactory<LogicalQueryStageStrategy>;
    static GCArgs prepare(PlanningOwnerAccess &access, Defaults defaults = {}, JoinSelectionConfig config = {},
            KeySupport key_support = {}) {
        return {catalyst::FieldCodec<Defaults>::store(access, defaults), config.join_selection.optimize_null_aware_anti_join,
            config.broadcast_hash_join.output_partitioning_expand_limit, catalyst::FieldCodec<KeySupport>::store(access, key_support)};
    }
public:
    LogicalQueryStageStrategy(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkStrategy(access), fields_(std::move(args)) {}
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
    void Trace(cppgc::Visitor *visitor) const override { SparkStrategy::Trace(visitor); fields_.Trace(visitor); }
private:
    Defaults defaults() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredDefaults>::read(access, fields_.get<0>()); }
    catalyst::PlanningFields<StoredDefaults, bool, int32_t, StoredKeySupport> fields_;
};
} // namespace lemo::execution::adaptive
