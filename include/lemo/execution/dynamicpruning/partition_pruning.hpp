// Spark 4.0.1 PartitionPruning.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/optimizer/join_selection_helper.hpp"
namespace lemo::execution::dynamicpruning {
class PartitionPruning final : public catalyst::Rule<catalyst::LogicalPlan>, public catalyst::PredicateHelper {
    using Stats = typename catalyst::FieldCodec<catalyst::StatisticsOptions>::Stored;
    using Factory = typename catalyst::FieldCodec<catalyst::DefaultLiteralFactory>::Stored;
    struct GCArgs {
        std::tuple<Stats, Factory> fields;
    };
    friend struct catalyst::NodeFactory<PartitionPruning>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::StatisticsOptions stats = {},
            catalyst::DefaultLiteralFactory factory = {}) {
        return {{catalyst::FieldCodec<catalyst::StatisticsOptions>::store(access, std::move(stats)),
            catalyst::FieldCodec<catalyst::DefaultLiteralFactory>::store(access, factory)}};
    }
public:
    PartitionPruning(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "org.apache.spark.sql.execution.dynamicpruning.PartitionPruning"),
          fields_(std::move(args.fields)) {}
    Ptr apply(const Ptr &) const override;
    static std::optional<Ptr> get_filterable_table_scan(catalyst::Expression::Ptr, Ptr);
    void Trace(cppgc::Visitor *visitor) const override {
        Rule::Trace(visitor);
        fields_.Trace(visitor);
    }
private:
    bool pruning_has_benefit(catalyst::Expression::Ptr, Ptr, catalyst::Expression::Ptr, Ptr) const;
    float calculate_plan_overhead(Ptr) const;
    Ptr insert_predicate(catalyst::Expression::Ptr, Ptr, const catalyst::Expression::Children &, Ptr,
        const catalyst::Expression::Children &, Ptr) const;
    Ptr prune(Ptr) const;
    catalyst::StatisticsOptions statistics() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<Stats>::read(access, fields_.get<0>());
    }
    catalyst::DefaultLiteralFactory default_literal() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<Factory>::read(access, fields_.get<1>());
    }
    catalyst::PlanningFields<Stats, Factory> fields_;
};
}
