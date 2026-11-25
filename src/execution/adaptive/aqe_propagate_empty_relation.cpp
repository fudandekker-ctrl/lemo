#include "cspark/execution/adaptive/aqe_propagate_empty_relation.hpp"
#include "cspark/execution/adaptive/logical_query_stage.hpp"
#include "cspark/execution/aggregate/sort_aggregate_exec.hpp"
#include "cspark/catalyst/plans/logical/empty_relation.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
namespace cspark::execution::adaptive {
namespace c = catalyst;
namespace {
using OrderedAggregate = aggregate::BaseAggregateExec<PartitioningPreservingUnaryExecNode<OrderPreservingUnaryExecNode>>;
std::optional<c::BigInt> materialized_rows(SparkPlan::Ptr plan) {
    const auto stage = c::CurrentAccess::get().cast<const QueryStageExec>(plan);
    return stage && stage->is_materialized() ? stage->get_runtime_statistics().row_count : std::nullopt;
}
template<class T> std::optional<c::BigInt> grouped_rows(SparkPlan::Ptr plan) {
    const auto aggregate = c::CurrentAccess::get().cast<const T>(plan);
    return aggregate && !aggregate->grouping_expressions().empty() ? materialized_rows(aggregate->child()) : std::nullopt;
}
}
AQEPropagateEmptyRelation::GCArgs AQEPropagateEmptyRelation::prepare(PlanningOwnerAccess &access,
        AllNullKeys fact, bool optimize, c::CastSupport::CastFactory cast, c::AliasProjectionOptions projection) {
    auto stored = c::FieldCodec<AllNullKeys>::store(access, fact);
    return {prepare_base(access, "org.apache.spark.sql.execution.adaptive.AQEPropagateEmptyRelation", std::move(cast), projection),
        {std::move(stored), optimize}};
}
std::optional<c::BigInt> AQEPropagateEmptyRelation::estimated_rows(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    if (access.cast<const c::EmptyRelation>(plan)) return c::BigInt(0);
    const auto logical = access.cast<const LogicalQueryStage>(plan);
    if (!logical) return {};
    const auto physical = logical->physical_spark_plan();
    if (access.cast<const QueryStageExec>(physical)) return materialized_rows(physical);
    if (auto rows = grouped_rows<aggregate::BaseAggregateExec<>>(physical)) return rows;
    return grouped_rows<OrderedAggregate>(physical);
}
bool AQEPropagateEmptyRelation::is_empty(const Ptr &plan) const {
    const bool root = c::CurrentAccess::get().cast<const LogicalQueryStage>(plan) && plan->get_tag_value(root_repartition).has_value();
    return PropagateEmptyRelationBase::is_empty(plan) || (!root && estimated_rows(plan) == std::optional<c::BigInt>(c::BigInt(0)));
}
bool AQEPropagateEmptyRelation::non_empty(const Ptr &plan) const {
    const auto rows = estimated_rows(plan);
    return PropagateEmptyRelationBase::non_empty(plan) || (rows && *rows > 0);
}
c::LogicalPlan::Ptr AQEPropagateEmptyRelation::empty(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<c::EmptyRelation>::make(access, plan);
}
bool AQEPropagateEmptyRelation::user_specified_repartition(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    const auto logical = access.cast<const LogicalQueryStage>(plan);
    const auto stage = logical ? access.cast<const ShuffleQueryStageExec>(logical->physical_spark_plan()) : PlanningBorrow<const ShuffleQueryStageExec>{};
    const auto shuffle = stage ? access.cast<const exchange::ShuffleExchangeLike>(stage->plan()) : PlanningBorrow<const exchange::ShuffleExchangeLike>{};
    if (!shuffle) return false;
    return shuffle->shuffle_origin() == exchange::ShuffleOrigin::REPARTITION_BY_COL ||
        shuffle->shuffle_origin() == exchange::ShuffleOrigin::REPARTITION_BY_NUM;
}
bool AQEPropagateEmptyRelation::can_execute_without_join(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    const auto logical = access.cast<const LogicalQueryStage>(plan);
    return !logical || !access.cast<const BroadcastQueryStageExec>(logical->physical_spark_plan());
}
bool AQEPropagateEmptyRelation::all_null_keys(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    const auto logical = access.cast<const LogicalQueryStage>(plan);
    const auto stage = logical ? access.cast<const BroadcastQueryStageExec>(logical->physical_spark_plan()) : PlanningBorrow<const BroadcastQueryStageExec>{};
    if (!stage || !stage->is_materialized()) return false;
    const auto fact = c::FieldRead<StoredFact>::read(access, fields_.get<0>());
    return fact && fact(stage);
}
c::LogicalPlan::Ptr AQEPropagateEmptyRelation::apply_internal(const Ptr &plan) const {
    // LogicalQueryStage readiness is mutable. Unknown RuleId deliberately
    // avoids an ineffective-rule cache that would skip the same tree later.
    return plan->transform_up_with_pruning([](const c::TreePatternBits &bits) {
        return bits.contains_pattern(c::TreePattern::LOGICAL_QUERY_STAGE) ||
            bits.contains_pattern(c::TreePattern::LOCAL_RELATION) ||
            bits.contains_pattern(c::TreePattern::TRUE_OR_FALSE_LITERAL);
    }, c::unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto join = c::CurrentAccess::get().cast<const c::Join>(node))
            if (c::ExtractSingleColumnNullAwareAntiJoin::unapply(*join, fields_.get<1>()) && all_null_keys(join->right()))
                return empty(node);
        return common_apply_func(node);
    });
}
} // namespace cspark::execution::adaptive
