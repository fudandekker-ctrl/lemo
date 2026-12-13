#include "gtest_runner.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include "managed_physical_fixture.hpp"

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// basicPhysicalOperators.scala:686-768; SparkStrategies.scala:995-1000,1032-1061;
// DataFrameSetOperationsSuite.scala:1141-1159,1477-1509. No data executor is
// provided by these planning fixtures; native coercion precedes physical Union.
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace x = e::exchange;
namespace d = duckdb;
using lemo::test::physical::make;
using lemo::test::physical::cast;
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
class Counter final : public e::PlanningHeapObject {
    struct GCArgs {};
    friend struct c::NodeFactory<Counter>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Counter(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access), fields_(std::make_tuple(0)) {}
    int value() const { return fields_.get<0>(); }
    void increment() const { ++fields_.get<0>(); }
private:
    mutable c::PlanningFields<int> fields_;
};
class Input final : public e::LeafExecNode {
    using StoredAttrs = c::FieldCodec<Attributes>::Stored;
    struct GCArgs { GCBase base; std::tuple<StoredAttrs, bool, bool, cppgc::Member<const Counter>> fields; };
    friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attributes output, bool columnar = false, bool rows = true, e::PlanningBorrow<const Counter> executions = {}) {
        if (!executions) executions = make<Counter>();
        return {prepare_base(access), {c::FieldCodec<Attributes>::store(access, output), columnar, rows, access.member(executions)}};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredAttrs>::read(access, fields_.get<0>()); }
    bool supports_columnar() const override { return fields_.get<1>(); }
    bool supports_row_based() const override { return fields_.get<2>(); }
    c::PartitioningPtr output_partitioning() const override { return make<c::RoundRobinPartitioning>(4); }
    c::SortOrder::Ordering output_ordering() const override {
        const auto attributes = output(); return attributes.empty() ? c::SortOrder::Ordering{} : c::SortOrder::Ordering{make<c::SortOrder>(attributes[0], c::SortDirection::ascending())};
    }
    std::string node_name() const override { return "UnionInputFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { auto attributes = output(); return {attributes.begin(), attributes.end()}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "fixture is leaf"); return make<Input>(output(), supports_columnar(), supports_row_based(), executions()); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        Attributes attributes;
        for (const auto &expression : expressions) { auto attribute = cast<c::Attribute>(expression); check(bool(attribute), "fixture output remains an Attribute"); attributes.push_back(attribute); }
        return make<Input>(attributes, supports_columnar(), supports_row_based(), executions());
    }
    bool same_parameters(const SparkPlan &other) const override {
        const auto &p = static_cast<const Input &>(other); const auto attributes = output(), theirs = p.output();
        if (supports_columnar() != p.supports_columnar() || supports_row_based() != p.supports_row_based()) return false;
        if (attributes.size() != theirs.size()) return false;
        for (size_t i = 0; i < attributes.size(); ++i) if (!attributes[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t result = size_t(supports_columnar()) * 31 + supports_row_based(); for (const auto &a : output()) result = result * 31 + a->hash_code(); return result; }
    e::PlanningRDD::Ptr do_execute() const override { executions()->increment(); throw std::logic_error("fixture has no computation backend"); }
    e::PlanningRDD::Ptr do_execute_columnar() const override { executions()->increment(); throw std::logic_error("fixture has no computation backend"); }
private:
    e::PlanningBorrow<const Counter> executions() const { return c::CurrentAccess::get().local(fields_.get<3>()); }
    c::PlanningFields<StoredAttrs, bool, bool, cppgc::Member<const Counter>> fields_;
};
class RelationStrategy final : public e::SparkStrategy {
    struct GCArgs {};
    friend struct c::NodeFactory<RelationStrategy>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    RelationStrategy(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : e::SparkStrategy(access) {}
    Candidates apply(const LP &plan) const override {
        if (!bool(cast<c::LocalRelation>(plan))) return {};
        return {make<Input>(plan->output())};
    }
};
class Planner final : public e::SparkPlanner {
    struct GCArgs {};
    friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Planner(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : e::SparkPlanner(access) {}
    std::vector<StrategyPtr> strategies() const override { return {make<RelationStrategy>(), make<e::BasicOperators>()}; }
};
auto attribute(const std::string &name, bool nullable = true) { return make<c::AttributeReference>(name, d::LogicalType::INTEGER, nullable); }
PP one(LP plan) {
    auto candidates = make<e::BasicOperators>()->apply(plan); check(candidates.size() == 1, "exactly one BasicOperators candidate"); return candidates[0];
}
void deferred(PP physical, LP logical) {
    auto later = cast<e::PlanLater>(physical); check(later && later->plan() == logical, "PlanLater preserves exact child LP identity");
}
void union_output() {
    const auto metadata = c::MetadataBuilder().put("owner", std::string("left")).build();
    auto left = make<c::AttributeReference>("first", d::LogicalType::INTEGER, false, metadata, c::ExprId::new_expr_id(), std::vector<std::string>{"qualified"});
    auto right = attribute("second", true);
    auto a = make<Input>(Attributes{left}), b = make<Input>(Attributes{right});
    auto node = make<e::UnionExec>(e::SparkPlan::Children{a,b,a});
    auto output = node->output()[0];
    check(output->nullable() && output->expr_id() == left->expr_id() && output->name() == left->name() &&
        output->qualifier() == left->qualifier() && output->metadata() == metadata, "Union ORs nullability while retaining first child's full attribute identity");
    check(node->children().to_vector() == e::SparkPlan::Children({a,b,a}), "Union preserves repeated child identity and branch order");
    check(bool(cast<c::UnknownPartitioning>(node->output_partitioning())) && node->output_partitioning()->num_partitions() == 0 && node->output_ordering().empty(), "Union declares unknown distribution and no ordering despite ordered children");
    check(node->required_child_distribution().size() == 3, "Union has one requirement per occurrence");
    for (const auto &distribution : node->required_child_distribution()) check(bool(cast<c::UnspecifiedDistribution>(distribution)), "Union has no full-input Gather requirement");
    check(make<e::exchange::EnsureRequirements>()->apply(node) == node && x::ValidateRequirements::validate(*node), "Union requirements validate without inserting Gather");
    auto clone = node->clone();
    check(clone->fast_equals(*node) && clone->hash_code() == node->hash_code() && clone->id() != node->id() && clone->same_result(*node), "Union cloning/canonicalization preserves all child fields");
    auto reversed = make<e::UnionExec>(e::SparkPlan::Children{b,a,a});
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
    auto nested_left = make<c::AttributeReference>("nested_first", type, false, metadata, c::ExprId::new_expr_id(), std::vector<std::string>{"left"}, facts_left);
    auto nested_right = make<c::AttributeReference>("nested_second", type, true, c::Metadata{}, c::ExprId::new_expr_id(), std::vector<std::string>{}, facts_right);
    auto nested = make<e::UnionExec>(e::SparkPlan::Children{make<Input>(Attributes{nested_left}), make<Input>(Attributes{nested_right})})->output()[0];
    auto facts = nested->type_annotations();
    check(nested->nullable() && nested->expr_id() == nested_left->expr_id() && nested->metadata() == metadata && nested->qualifier() == nested_left->qualifier(), "nested nullability merge retains left top-level identity");
    check(!facts->fields()[0].nullable && facts->fields()[0].metadata == metadata && facts->fields()[0].type_annotations->fields()[0].nullable &&
        facts->fields()[0].type_annotations->fields()[0].metadata == metadata && facts->fields()[1].nullable &&
        facts->fields()[1].type_annotations->contains_null() == std::optional<bool>(true) &&
        facts->fields()[1].type_annotations->children()[0]->fields()[0].nullable, "struct/list nested nullability OR does not discard first field metadata");
    auto wrong_type = make<Input>(Attributes{make<c::AttributeReference>("big", d::LogicalType::BIGINT)});
    rejects([&] { make<e::UnionExec>(e::SparkPlan::Children{a,wrong_type})->output(); }, "Union cannot merge incompatible native types");
    rejects([&] { make<e::UnionExec>(e::SparkPlan::Children{a,make<Input>(Attributes{left,right})})->output(); }, "arity mismatch");
    rejects([&] { make<e::UnionExec>(e::SparkPlan::Children{PP{}}); }, "nonnull children");
}
void modes_and_rejection() {
    auto key = attribute("key"); auto executions = make<Counter>();
    for (bool col_left : {false,true}) for (bool row_left : {false,true})
        for (bool col_right : {false,true}) for (bool row_right : {false,true}) {
            auto left = make<Input>(Attributes{key}, col_left, row_left, executions);
            auto right = make<Input>(Attributes{key}, col_right, row_right, executions);
            auto node = make<e::UnionExec>(e::SparkPlan::Children{left,right});
            check(node->supports_columnar() == (col_left && col_right) && node->supports_row_based() == (row_left && row_right), "Union columnar/row forall capabilities are independent");
        }
    auto empty = make<e::UnionExec>(e::SparkPlan::Children{});
    check(empty->supports_columnar() && empty->supports_row_based() && empty->output().empty(), "empty Union has source forall-true mode flags and empty schema");
    auto source = make<Input>(Attributes{key}, true, true, executions);
    auto union_node = make<e::UnionExec>(e::SparkPlan::Children{source,source});
    rejects([&] { union_node->execute(); }, "native RDD backend unavailable");
    rejects([&] { union_node->execute_columnar(); }, "native RDD backend unavailable");
    for (int32_t count : {1,2,7}) {
        auto coalesce = make<e::CoalesceExec>(count, source);
        check(coalesce->num_partitions() == count && coalesce->output() == source->output() && coalesce->output_ordering().empty() &&
            coalesce->output_partitioning()->num_partitions() == count, "Coalesce keeps output and declared count without copying child order");
        check((count == 1) == bool(bool(cast<c::SinglePartition>(coalesce->output_partitioning()))), "only count one declares SinglePartition");
        if (count != 1) check(bool(cast<c::UnknownPartitioning>(coalesce->output_partitioning())), "other Coalesce counts declare UnknownPartitioning");
        check(bool(cast<c::UnspecifiedDistribution>(coalesce->required_child_distribution()[0])) &&
            make<x::EnsureRequirements>()->apply(coalesce) == coalesce && x::ValidateRequirements::validate(*coalesce), "narrow Coalesce has no child Gather");
        auto copied = cast<e::CoalesceExec>(coalesce->clone());
        check(copied && copied->num_partitions() == count && copied->fast_equals(*coalesce) && copied->hash_code() == coalesce->hash_code() && copied->same_result(*coalesce), "Coalesce clone retains count and child identity");
        auto other = make<e::CoalesceExec>(count + 1, source);
        check(!coalesce->same_result(*other), "Coalesce canonical identity includes partition count");
        rejects([&] { coalesce->execute(); }, "native RDD backend unavailable");
    }
    check(executions->value() == 0, "missing Union/Coalesce backends reject before executing input");
}
void planning() {
    auto a = attribute("a"), b = attribute("b");
    auto first = make<c::LocalRelation>(c::LogicalPlan::Attributes{a});
    auto second = make<c::LocalRelation>(c::LogicalPlan::Attributes{b});
    auto nested = make<c::Union>(c::LogicalPlan::Children{second,first});
    auto logical = make<c::Union>(c::LogicalPlan::Children{first,nested,first});
    auto direct = cast<e::UnionExec>(one(logical));
    check(direct && direct->children().size() == 3, "strategy retains every Union branch occurrence");
    deferred(direct->children()[0], first); deferred(direct->children()[1], nested); deferred(direct->children()[2], first);
    auto planner = make<Planner>();
    auto physical = cast<e::UnionExec>(planner->plan(logical).next());
    check(physical && physical->children().size() == 3 && physical->logical_link() == logical && physical->children()[0]->output()[0]->expr_id() == a->expr_id() &&
        physical->children()[2]->output()[0]->expr_id() == a->expr_id(), "recursive planner preserves repeated LP identity and order without dropping occurrences");
    auto inner = cast<e::UnionExec>(physical->children()[1]);
    check(inner && inner->children().size() == 2 && inner->children()[0]->output()[0]->expr_id() == b->expr_id() && inner->children()[1]->output()[0]->expr_id() == a->expr_id(), "nested Union preserves both ordered branches");
    check(!physical->exists([](const PP &node) { return bool(cast<e::PlanLater>(node)); }) &&
        make<x::EnsureRequirements>()->apply(physical) == physical && x::ValidateRequirements::validate(*physical), "real recursive Union planning clears PlanLater and needs no Gather");
    for (bool shuffle : {false,true}) for (int32_t count : {1,8}) {
        auto lp = make<c::Repartition>(count, shuffle, first); auto pp = one(lp);
        if (shuffle) {
            auto exchange = cast<x::ShuffleExchangeExec>(pp);
            check(exchange && exchange->shuffle_origin() == x::ShuffleOrigin::REPARTITION_BY_NUM && *exchange->output_partitioning() == *lp->partitioning() && !exchange->advisory_partition_size(), "shuffle Repartition uses source partition descriptor and BY_NUM origin");
        } else {
            auto coalesce = cast<e::CoalesceExec>(pp); check(coalesce && coalesce->num_partitions() == count, "nonshuffle Repartition selects narrow Coalesce");
        }
        deferred(pp->children()[0], first);
        auto resolved = planner->plan(lp).next(); check(resolved->children()[0]->logical_link() == first, "repartition child resolves through actual SparkPlanner");
    }
    struct ByExpressionCase { c::Expression::Children keys; std::optional<int32_t> count; x::ShuffleOrigin origin; };
    const std::vector<ByExpressionCase> cases{{{}, {}, x::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE},
        {{a}, {}, x::ShuffleOrigin::REPARTITION_BY_COL}, {{a}, 9, x::ShuffleOrigin::REPARTITION_BY_NUM},
        {{}, 1, x::ShuffleOrigin::REPARTITION_BY_NUM},
        {{make<c::SortOrder>(a,c::SortDirection::descending())}, 9, x::ShuffleOrigin::REPARTITION_BY_NUM}};
    for (const auto &scenario : cases) {
        auto lp = make<c::RepartitionByExpression>(scenario.keys, first, scenario.count,
            scenario.count ? std::optional<int64_t>{} : std::optional<int64_t>{4096}, c::PartitionExpressionOptions{37});
        auto exchange = cast<x::ShuffleExchangeExec>(one(lp));
        check(exchange && exchange->shuffle_origin() == scenario.origin && exchange->output_partitioning() == lp->partitioning() &&
            exchange->output_partitioning()->num_partitions() == scenario.count.value_or(37) && exchange->advisory_partition_size() == lp->opt_advisory_partition_size(), "ByExpression preserves all three origin branches, count snapshot and advisory size");
        deferred(exchange->child(), first);
        auto copied = cast<x::ShuffleExchangeExec>(exchange->clone());
        check(copied && copied->shuffle_origin() == exchange->shuffle_origin() && copied->advisory_partition_size() == exchange->advisory_partition_size() && copied->same_result(*exchange), "strategy Exchange copy retains LP-derived fields");
    }
    for (bool keys : {false,true}) {
        auto lp = make<c::RebalancePartitions>(keys ? c::Expression::Children{a} : c::Expression::Children{}, first,
            std::nullopt, 2048, c::PartitionExpressionOptions{23});
        auto exchange = cast<x::ShuffleExchangeExec>(one(lp));
        check(exchange && exchange->shuffle_origin() == (keys ? x::ShuffleOrigin::REBALANCE_PARTITIONS_BY_COL : x::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE) &&
            exchange->output_partitioning() == lp->partitioning() && exchange->output_partitioning()->num_partitions() == 23 && exchange->advisory_partition_size() == 2048, "Rebalance preserves both origins and immutable LP count/advisory snapshot");
        deferred(exchange->child(), first);
        auto count_one = make<c::RebalancePartitions>(keys ? c::Expression::Children{a} : c::Expression::Children{}, first, 1);
        auto one_exchange = cast<x::ShuffleExchangeExec>(one(count_one));
        check(one_exchange && one_exchange->output_partitioning()->num_partitions() == 1 &&
            one_exchange->output_partitioning() == count_one->partitioning(),
            "explicit Rebalance count one preserves its LP descriptor without synthesizing a different partition family");
    }
    rejects([&] { make<c::Repartition>(0, true, first); }, "positive");
}
} // namespace

TEST(SparkUnionRepartition, UnionOutput) {
    lemo::test::physical::owner_run([] {
        union_output();
    });
}

TEST(SparkUnionRepartition, ModesAndRejection) {
    lemo::test::physical::owner_run([] {
        modes_and_rejection();
    });
}

TEST(SparkUnionRepartition, Planning) {
    lemo::test::physical::owner_run([] {
        planning();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
