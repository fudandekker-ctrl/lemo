#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// basicPhysicalOperators.scala:686-768; SparkStrategies.scala:995-1000,1032-1061;
// DataFrameSetOperationsSuite.scala:1141-1159,1477-1509. No data executor is
// provided by these planning fixtures; native coercion precedes physical Union.
namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace x = e::exchange;
namespace d = duckdb;
using PP = e::SparkPlan::Ptr;
using LP = c::LogicalPlan::Ptr;
using Attributes = e::SparkPlan::Attributes;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *message) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected explicit planning/backend rejection");
}
class Input final : public e::LeafExecNode {
public:
    Input(Attributes output, bool columnar = false, bool rows = true, std::shared_ptr<int> executions = std::make_shared<int>(0))
        : output_(std::move(output)), columnar_(columnar), rows_(rows), executions_(std::move(executions)) {}
    Attributes output() const override { return output_; }
    bool supports_columnar() const override { return columnar_; }
    bool supports_row_based() const override { return rows_; }
    c::PartitioningPtr output_partitioning() const override { return std::make_shared<c::RoundRobinPartitioning>(4); }
    c::SortOrder::Ordering output_ordering() const override {
        return output_.empty() ? c::SortOrder::Ordering{} : c::SortOrder::Ordering{std::make_shared<c::SortOrder>(output_[0], c::SortDirection::ascending())};
    }
    std::string node_name() const override { return "UnionInputFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {output_.begin(), output_.end()}; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "input is leaf"); return std::make_shared<Input>(output_, columnar_, rows_, executions_);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        Attributes output;
        for (const auto &expression : expressions) {
            auto attribute = std::dynamic_pointer_cast<const c::Attribute>(expression); check(bool(attribute), "fixture output is Attribute"); output.push_back(attribute);
        }
        return std::make_shared<Input>(output, columnar_, rows_, executions_);
    }
    bool same_parameters(const SparkPlan &other) const override {
        const auto &p = static_cast<const Input &>(other);
        if (columnar_ != p.columnar_ || rows_ != p.rows_ || output_.size() != p.output_.size()) return false;
        for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*p.output_[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t result = size_t(columnar_) * 31 + rows_;
        for (const auto &attribute : output_) result = result * 31 + attribute->hash_code(); return result;
    }
    BatchRDDPtr do_execute() const override { ++*executions_; throw std::logic_error("input fixture has no compute backend"); }
    BatchRDDPtr do_execute_columnar() const override { ++*executions_; throw std::logic_error("input fixture has no compute backend"); }
private:
    const Attributes output_;
    const bool columnar_, rows_;
    const std::shared_ptr<int> executions_;
};
class RelationStrategy final : public e::SparkStrategy {
public:
    Candidates apply(const LP &plan) const override {
        if (!dynamic_cast<const c::LocalRelation *>(plan.get())) return {};
        return {std::make_shared<Input>(plan->output())};
    }
};
class Planner final : public e::SparkPlanner {
public:
    std::vector<StrategyPtr> strategies() const override { return {std::make_shared<RelationStrategy>(), std::make_shared<e::BasicOperators>()}; }
};
auto attribute(const std::string &name, bool nullable = true) { return std::make_shared<c::AttributeReference>(name, d::LogicalType::INTEGER, nullable); }
PP one(LP plan) {
    auto candidates = e::BasicOperators().apply(plan); check(candidates.size() == 1, "exactly one BasicOperators candidate"); return candidates[0];
}
void deferred(PP physical, LP logical) {
    auto later = std::dynamic_pointer_cast<const e::PlanLater>(physical); check(later && later->plan() == logical, "PlanLater preserves exact child LP identity");
}
void union_output() {
    const auto metadata = c::MetadataBuilder().put("owner", std::string("left")).build();
    auto left = std::make_shared<c::AttributeReference>("first", d::LogicalType::INTEGER, false, metadata, c::ExprId::new_expr_id(), std::vector<std::string>{"qualified"});
    auto right = attribute("second", true);
    auto a = std::make_shared<Input>(Attributes{left}), b = std::make_shared<Input>(Attributes{right});
    auto node = std::make_shared<e::UnionExec>(e::SparkPlan::Children{a,b,a});
    auto output = node->output()[0];
    check(output->nullable() && output->expr_id() == left->expr_id() && output->name() == left->name() &&
        output->qualifier() == left->qualifier() && output->metadata() == metadata, "Union ORs nullability while retaining first child's full attribute identity");
    check(node->children() == e::SparkPlan::Children({a,b,a}), "Union preserves repeated child identity and branch order");
    check(dynamic_cast<const c::UnknownPartitioning *>(node->output_partitioning().get()) && node->output_partitioning()->num_partitions() == 0 && node->output_ordering().empty(), "Union declares unknown distribution and no ordering despite ordered children");
    check(node->required_child_distribution().size() == 3, "Union has one requirement per occurrence");
    for (const auto &distribution : node->required_child_distribution()) check(dynamic_cast<const c::UnspecifiedDistribution *>(distribution.get()), "Union has no full-input Gather requirement");
    check(e::exchange::EnsureRequirements().apply(node) == node && x::ValidateRequirements::validate(*node), "Union requirements validate without inserting Gather");
    auto clone = node->clone();
    check(clone->fast_equals(*node) && clone->hash_code() == node->hash_code() && clone->id() != node->id() && clone->same_result(*node), "Union cloning/canonicalization preserves all child fields");
    auto reversed = std::make_shared<e::UnionExec>(e::SparkPlan::Children{b,a,a});
    check(!node->fast_equals(*reversed) && reversed->output()[0]->expr_id() == right->expr_id(), "branch order remains part of structural/output identity");
    const auto inner_type = d::LogicalType::STRUCT({{"value", d::LogicalType::INTEGER}});
    const auto list_type = d::LogicalType::LIST(inner_type);
    const auto type = d::LogicalType::STRUCT({{"nested", inner_type}, {"items", list_type}});
    auto inner_left = c::TypeAnnotations::struct_type(inner_type, {{"value", d::LogicalType::INTEGER, false, metadata, {}}});
    auto inner_right = c::TypeAnnotations::struct_type(inner_type, {{"value", d::LogicalType::INTEGER, true, {}, {}}});
    auto facts_left = c::TypeAnnotations::struct_type(type, {{"nested", inner_type, false, metadata, inner_left},
        {"items", list_type, false, {}, c::TypeAnnotations::collection(list_type, false, inner_left)}});
    auto facts_right = c::TypeAnnotations::struct_type(type, {{"nested", inner_type, false, {}, inner_right},
        {"items", list_type, true, {}, c::TypeAnnotations::collection(list_type, true, inner_right)}});
    auto nested_left = std::make_shared<c::AttributeReference>("nested_first", type, false, metadata, c::ExprId::new_expr_id(), std::vector<std::string>{"left"}, facts_left);
    auto nested_right = std::make_shared<c::AttributeReference>("nested_second", type, true, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, facts_right);
    auto nested = std::make_shared<e::UnionExec>(e::SparkPlan::Children{std::make_shared<Input>(Attributes{nested_left}), std::make_shared<Input>(Attributes{nested_right})})->output()[0];
    auto facts = nested->type_annotations();
    check(nested->nullable() && nested->expr_id() == nested_left->expr_id() && nested->metadata() == metadata && nested->qualifier() == nested_left->qualifier(), "nested nullability merge retains left top-level identity");
    check(!facts->fields()[0].nullable && facts->fields()[0].metadata == metadata && facts->fields()[0].type_annotations->fields()[0].nullable &&
        facts->fields()[0].type_annotations->fields()[0].metadata == metadata && facts->fields()[1].nullable &&
        facts->fields()[1].type_annotations->contains_null() == std::optional<bool>(true) &&
        facts->fields()[1].type_annotations->children()[0]->fields()[0].nullable, "struct/list nested nullability OR does not discard first field metadata");
    auto wrong_type = std::make_shared<Input>(Attributes{std::make_shared<c::AttributeReference>("big", d::LogicalType::BIGINT)});
    rejects([&] { e::UnionExec({a,wrong_type}).output(); }, "aligned native types");
    rejects([&] { e::UnionExec({a,std::make_shared<Input>(Attributes{left,right})}).output(); }, "arity mismatch");
    rejects([&] { e::UnionExec invalid({PP{}}); }, "nonnull children");
}
void modes_and_rejection() {
    auto key = attribute("key"); auto executions = std::make_shared<int>(0);
    for (bool col_left : {false,true}) for (bool row_left : {false,true})
        for (bool col_right : {false,true}) for (bool row_right : {false,true}) {
            auto left = std::make_shared<Input>(Attributes{key}, col_left, row_left, executions);
            auto right = std::make_shared<Input>(Attributes{key}, col_right, row_right, executions);
            e::UnionExec node({left,right});
            check(node.supports_columnar() == (col_left && col_right) && node.supports_row_based() == (row_left && row_right), "Union columnar/row forall capabilities are independent");
        }
    auto empty = std::make_shared<e::UnionExec>(e::SparkPlan::Children{});
    check(empty->supports_columnar() && empty->supports_row_based() && empty->output().empty(), "empty Union has source forall-true mode flags and empty schema");
    auto source = std::make_shared<Input>(Attributes{key}, true, true, executions);
    auto union_node = std::make_shared<e::UnionExec>(e::SparkPlan::Children{source,source});
    rejects([&] { union_node->execute(); }, "distributed native RDD union backend");
    rejects([&] { union_node->execute_columnar(); }, "distributed native RDD union backend");
    for (int32_t count : {1,2,7}) {
        auto coalesce = std::make_shared<e::CoalesceExec>(count, source);
        check(coalesce->num_partitions() == count && coalesce->output() == source->output() && coalesce->output_ordering().empty() &&
            coalesce->output_partitioning()->num_partitions() == count, "Coalesce keeps output and declared count without copying child order");
        check((count == 1) == bool(dynamic_cast<const c::SinglePartition *>(coalesce->output_partitioning().get())), "only count one declares SinglePartition");
        if (count != 1) check(dynamic_cast<const c::UnknownPartitioning *>(coalesce->output_partitioning().get()), "other Coalesce counts declare UnknownPartitioning");
        check(dynamic_cast<const c::UnspecifiedDistribution *>(coalesce->required_child_distribution()[0].get()) &&
            x::EnsureRequirements().apply(coalesce) == coalesce && x::ValidateRequirements::validate(*coalesce), "narrow Coalesce has no child Gather");
        auto copied = std::dynamic_pointer_cast<const e::CoalesceExec>(coalesce->clone());
        check(copied && copied->num_partitions() == count && copied->fast_equals(*coalesce) && copied->hash_code() == coalesce->hash_code() && copied->same_result(*coalesce), "Coalesce clone retains count and child identity");
        auto other = std::make_shared<e::CoalesceExec>(count + 1, source);
        check(!coalesce->same_result(*other), "Coalesce canonical identity includes partition count");
        rejects([&] { coalesce->execute(); }, "distributed native narrow RDD backend");
    }
    check(*executions == 0, "unimplemented Union/Coalesce backends reject before executing input");
}
void planning() {
    auto a = attribute("a"), b = attribute("b");
    auto first = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{a});
    auto second = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{b});
    auto nested = std::make_shared<c::Union>(c::LogicalPlan::Children{second,first});
    auto logical = std::make_shared<c::Union>(c::LogicalPlan::Children{first,nested,first});
    auto direct = std::dynamic_pointer_cast<const e::UnionExec>(one(logical));
    check(direct && direct->children().size() == 3, "strategy retains every Union branch occurrence");
    deferred(direct->children()[0], first); deferred(direct->children()[1], nested); deferred(direct->children()[2], first);
    auto planner = std::make_shared<Planner>();
    auto physical = std::dynamic_pointer_cast<const e::UnionExec>(planner->plan(logical).next());
    check(physical && physical->children().size() == 3 && physical->logical_link() == logical && physical->children()[0]->output()[0]->expr_id() == a->expr_id() &&
        physical->children()[2]->output()[0]->expr_id() == a->expr_id(), "recursive planner preserves repeated LP identity and order without dropping occurrences");
    auto inner = std::dynamic_pointer_cast<const e::UnionExec>(physical->children()[1]);
    check(inner && inner->children().size() == 2 && inner->children()[0]->output()[0]->expr_id() == b->expr_id() && inner->children()[1]->output()[0]->expr_id() == a->expr_id(), "nested Union preserves both ordered branches");
    check(!physical->exists([](const PP &node) { return dynamic_cast<const e::PlanLater *>(node.get()) != nullptr; }) &&
        x::EnsureRequirements().apply(physical) == physical && x::ValidateRequirements::validate(*physical), "real recursive Union planning clears PlanLater and needs no Gather");
    for (bool shuffle : {false,true}) for (int32_t count : {1,8}) {
        auto lp = std::make_shared<c::Repartition>(count, shuffle, first); auto pp = one(lp);
        if (shuffle) {
            auto exchange = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(pp);
            check(exchange && exchange->shuffle_origin() == x::ShuffleOrigin::REPARTITION_BY_NUM && *exchange->output_partitioning() == *lp->partitioning() && !exchange->advisory_partition_size(), "shuffle Repartition uses source partition descriptor and BY_NUM origin");
        } else {
            auto coalesce = std::dynamic_pointer_cast<const e::CoalesceExec>(pp); check(coalesce && coalesce->num_partitions() == count, "nonshuffle Repartition selects narrow Coalesce");
        }
        deferred(pp->children()[0], first);
        auto resolved = planner->plan(lp).next(); check(resolved->children()[0]->logical_link() == first, "repartition child resolves through actual SparkPlanner");
    }
    struct ByExpressionCase { c::Expression::Children keys; std::optional<int32_t> count; x::ShuffleOrigin origin; };
    const std::vector<ByExpressionCase> cases{{{}, {}, x::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE},
        {{a}, {}, x::ShuffleOrigin::REPARTITION_BY_COL}, {{a}, 9, x::ShuffleOrigin::REPARTITION_BY_NUM},
        {{}, 1, x::ShuffleOrigin::REPARTITION_BY_NUM},
        {{std::make_shared<c::SortOrder>(a,c::SortDirection::descending())}, 9, x::ShuffleOrigin::REPARTITION_BY_NUM}};
    for (const auto &scenario : cases) {
        auto lp = std::make_shared<c::RepartitionByExpression>(scenario.keys, first, scenario.count,
            scenario.count ? std::optional<int64_t>{} : std::optional<int64_t>{4096}, c::PartitionExpressionOptions{37});
        auto exchange = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(one(lp));
        check(exchange && exchange->shuffle_origin() == scenario.origin && exchange->output_partitioning() == lp->partitioning() &&
            exchange->output_partitioning()->num_partitions() == scenario.count.value_or(37) && exchange->advisory_partition_size() == lp->opt_advisory_partition_size(), "ByExpression preserves all three origin branches, count snapshot and advisory size");
        deferred(exchange->child(), first);
        auto copied = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(exchange->clone());
        check(copied && copied->shuffle_origin() == exchange->shuffle_origin() && copied->advisory_partition_size() == exchange->advisory_partition_size() && copied->same_result(*exchange), "strategy Exchange copy retains LP-derived fields");
    }
    for (bool keys : {false,true}) {
        auto lp = std::make_shared<c::RebalancePartitions>(keys ? c::Expression::Children{a} : c::Expression::Children{}, first,
            std::nullopt, 2048, c::PartitionExpressionOptions{23});
        auto exchange = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(one(lp));
        check(exchange && exchange->shuffle_origin() == (keys ? x::ShuffleOrigin::REBALANCE_PARTITIONS_BY_COL : x::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE) &&
            exchange->output_partitioning() == lp->partitioning() && exchange->output_partitioning()->num_partitions() == 23 && exchange->advisory_partition_size() == 2048, "Rebalance preserves both origins and immutable LP count/advisory snapshot");
        deferred(exchange->child(), first);
        auto count_one = std::make_shared<c::RebalancePartitions>(keys ? c::Expression::Children{a} : c::Expression::Children{}, first, 1);
        auto one_exchange = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(one(count_one));
        check(one_exchange && one_exchange->output_partitioning()->num_partitions() == 1 &&
            one_exchange->output_partitioning() == count_one->partitioning(),
            "explicit Rebalance count one preserves its LP descriptor without synthesizing a different partition family");
    }
    rejects([&] { c::Repartition invalid(0, true, first); }, "positive");
}
} // namespace
int main() {
    try { union_output(); modes_and_rejection(); planning(); std::cout << "Union/repartition permanent planning contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
