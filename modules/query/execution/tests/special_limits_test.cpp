#include "gtest_runner.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/remove_redundant_sorts.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/return_answer.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/spark_task/region.hpp"
#include "lemo/execution/sort_exec.hpp"
#include <iostream>
#include "managed_physical_fixture.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include <limits>

// Fixed Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// SparkStrategies.scala:85-137; limit.scala:48-177,310-411;
// PlannerSuite.scala:203-262,1310-1325 (SPARK-39890); SQLConf.scala:4101-4108;
// ByteArrayUtils.MAX_ROUNDED_ARRAY_LENGTH. These are planning/explicit rejection
// tests, not a replacement for unimplemented distributed collection execution.
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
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
    throw std::runtime_error("expected explicit rejection");
}
// Real PP leaf role only; no scan, row evaluator or fake distributed executor.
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
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attributes output, e::PlanningBorrow<const Counter> executions = {}) {
        if (!executions) executions = make<Counter>();
        return {prepare_base(access), {c::FieldCodec<Attributes>::store(access, output), false, true, access.member(executions)}};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredAttrs>::read(access, fields_.get<0>()); }
    bool supports_columnar() const override { return fields_.get<1>(); }
    bool supports_row_based() const override { return fields_.get<2>(); }
    c::PartitioningPtr output_partitioning() const override { return make<c::RoundRobinPartitioning>(3); }

    std::string node_name() const override { return "SpecialLimitInputFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { auto attributes = output(); return {attributes.begin(), attributes.end()}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "fixture is leaf"); return make<Input>(output(), executions()); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        Attributes attributes;
        for (const auto &expression : expressions) { auto attribute = cast<c::Attribute>(expression); check(bool(attribute), "fixture output remains an Attribute"); attributes.push_back(attribute); }
        return make<Input>(attributes, executions());
    }
    bool same_parameters(const SparkPlan &other) const override {
        const auto &p = static_cast<const Input &>(other); const auto attributes = output(), theirs = p.output();

        if (attributes.size() != theirs.size()) return false;
        for (size_t i = 0; i < attributes.size(); ++i) if (!attributes[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t result = 0; for (const auto &a : output()) result = result * 31 + a->hash_code(); return result; }
    e::PlanningRDD::Ptr do_execute() const override { executions()->increment(); throw std::logic_error("fixture has no computation backend"); }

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
    std::vector<StrategyPtr> strategies() const override {
        return {make<e::SpecialLimits>(), make<RelationStrategy>(), make<e::BasicOperators>()};
    }
};
auto integer(int32_t value) { return make<c::Literal>(d::Value::INTEGER(value)); }
auto attribute(const char *name) { return make<c::AttributeReference>(name, d::LogicalType::INTEGER); }
PP one(const e::SpecialLimits &strategy, LP logical) {
    auto candidates = strategy.apply(logical); check(candidates.size() == 1, "one SpecialLimits candidate required"); return candidates[0];
}
void deferred(PP plan, LP expected) {
    auto later = cast<e::PlanLater>(plan);
    check(later && later->plan() == expected, "PlanLater retains exact remaining logical subtree");
}
LP answer(LP child) { return make<c::ReturnAnswer>(std::move(child)); }
std::vector<LP> shapes(LP child) {
    return {make<c::Offset>(integer(2), c::Limit::apply(integer(5), child)),
        make<c::GlobalLimit>(integer(3), make<c::Offset>(integer(2), make<c::LocalLimit>(integer(5), child))),
        c::Limit::apply(integer(5), child)};
}
void strategy_shapes() {
    auto k = attribute("k"), v = attribute("v");
    auto relation = make<c::LocalRelation>(c::LogicalPlan::Attributes{k, v});
    auto order = make<c::SortOrder>(k, c::SortDirection::ascending());
    auto sort = make<c::Sort>(c::SortOrder::Ordering{order}, true, relation);
    auto alias = make<c::Alias>(k, "renamed");
    c::AliasProjectionOptions options; options.candidate_limit = 2; options.empty_to_null_ordering_compatible = true;
    auto project = make<c::Project>(c::Project::ProjectList{v, alias}, sort, options);
    auto special = make<e::SpecialLimits>(6);
    for (LP child : std::vector<LP>{sort, project}) {
        auto variants = shapes(child);
        for (size_t i = 0; i < variants.size(); ++i) for (bool root : {false, true}) {
            auto top = cast<e::TakeOrderedAndProjectExec>(one(*special, root ? answer(variants[i]) : variants[i]));
            check(top && top->limit() == 5 && top->offset() == (i == 2 ? 0 : 2) && top->sort_order()[0] == order,
                "six TopK source shapes match root and middle with correct upper bound/offset/order");
            deferred(top->child(), relation);
            auto expected = child == project ? project->output() : relation->output();
            check(top->output().size() == expected.size(), "TopK preserves direct/project output width");
            for (size_t j = 0; j < expected.size(); ++j) check(top->output()[j]->expr_id() == expected[j]->expr_id(), "TopK preserves output order and ExprIds");
            if (child == project) {
                auto physical_expected = make<e::TakeOrderedAndProjectExec>(5, top->sort_order(), top->project_list(), top->child(), top->offset(), options);
                check(top->fast_equals(*physical_expected) && top->hash_code() == physical_expected->hash_code(), "logical Project alias options reach TopK constructor unchanged");
            }
            auto threshold = make<e::SpecialLimits>(5);
            check(threshold->apply(variants[i]).empty(), "strict threshold equality prevents middle TopK including sum+offset");
            check(bool(cast<e::CollectLimitExec>(one(*threshold, answer(variants[i])))), "strict threshold equality chooses root CollectLimit fallback");
        }
    }
    // OffsetAndLimit compares combined count 3+2, rather than its outer 3.
    check(make<e::SpecialLimits>(4)->apply(shapes(sort)[1]).empty(), "sum plus offset participates in TopK threshold");
    const int32_t default_threshold = std::numeric_limits<int32_t>::max() - 15;
    check(make<e::SpecialLimits>()->apply(c::Limit::apply(integer(default_threshold), sort)).empty(), "default equals fixed ByteArrayUtils cap and remains strict");
    check(!make<e::SpecialLimits>()->apply(c::Limit::apply(integer(default_threshold - 1), sort)).empty(), "one below fixed default cap permits descriptor selection");
    auto local_sort = make<c::Sort>(c::SortOrder::Ordering{order}, false, relation);
    auto filter = make<c::Filter>(c::Literal::true_literal(), sort);
    for (LP unmatched : std::vector<LP>{local_sort, filter, relation}) {
        auto logical = c::Limit::apply(integer(5), unmatched);
        check(special->apply(logical).empty(), "local Sort/Filter/unsorted middle limit does not match TopK");
        auto collect = cast<e::CollectLimitExec>(one(*special, answer(logical)));
        check(collect && collect->limit() == 5 && collect->offset() == 0, "root fallback collects unmatched normal Limit"); deferred(collect->child(), unmatched);
    }
    auto unsorted_shapes = shapes(relation);
    for (size_t i = 0; i < unsorted_shapes.size(); ++i) {
        check(special->apply(unsorted_shapes[i]).empty(), "middle fallback remains BasicOperators responsibility");
        auto collect = cast<e::CollectLimitExec>(one(*special, answer(unsorted_shapes[i])));
        check(collect && collect->limit() == 5 && collect->offset() == (i == 2 ? 0 : 2),
            "root fallback composite CollectLimit retains combined upper bound and skip"); deferred(collect->child(), relation);
    }
    auto offset = cast<e::CollectLimitExec>(one(*special, answer(make<c::Offset>(integer(2), relation))));
    check(offset && offset->limit() == -1 && offset->offset() == 2, "root offset-only uses legal Collect sentinel"); deferred(offset->child(), relation);
    auto tail = cast<e::CollectTailExec>(one(*special, answer(make<c::Tail>(integer(4), relation))));
    check(tail && tail->limit() == 4, "root Tail selects CollectTail"); deferred(tail->child(), relation);
    deferred(one(*special, answer(relation)), relation);
    const auto folded_count=make<c::Literal>(d::Value::BIGINT(5));
    const auto folded_topk=cast<e::TakeOrderedAndProjectExec>(one(*special,c::Limit::apply(folded_count,sort)));
    check(folded_topk && folded_topk->limit()==5,"folded BIGINT Limit selects the exact TopK bound");
    const auto folded_offset=cast<e::CollectLimitExec>(one(*special,answer(make<c::Offset>(folded_count,relation))));
    check(folded_offset && folded_offset->offset()==5,"folded BIGINT Offset keeps its exact skip");
    const auto wide_tail=make<c::Tail>(folded_count,relation);
    deferred(one(*special,answer(wide_tail)),wide_tail);
    const c::Expression::Children invalid{make<c::Literal>(d::Value::BIGINT(int64_t{INT32_MAX}+1)),
        make<c::Literal>(d::Value::BIGINT(-1)), make<c::Literal>(d::Value(d::LogicalType::BIGINT)),
        make<c::Literal>(d::Value::DOUBLE(5)), make<c::Literal>(d::Value::SMALLINT(5)),
        make<c::Literal>(d::Value("5")), make<c::Literal>(d::Value(d::LogicalType::INTEGER)),
        k, make<c::Add>(integer(2), integer(3))};
    for (const auto &value : invalid) {
        for (LP logical : std::vector<LP>{c::Limit::apply(value, sort), make<c::Offset>(value, relation), make<c::Tail>(value, relation)}) {
            check(special->apply(logical).empty(), "SpecialLimits does not evaluate expressions or narrow unsupported counts");
            deferred(one(*special, answer(logical)), logical);
        }
    }
    rejects([&] { one(*special, answer(make<c::Tail>(integer(-1), relation))); }, "CollectTail requires");
    rejects([&] { one(*special, answer(make<c::Offset>(integer(0), relation))); }, "CollectLimit requires");
}
void node_contracts() {
    auto k = attribute("k"), v = attribute("v"); auto executions = make<Counter>();
    auto source = make<Input>(Attributes{k, v}, executions);
    auto alias = make<c::Alias>(k, "renamed");
    auto order = make<c::SortOrder>(k, c::SortDirection::ascending());
    c::AliasProjectionOptions options; options.candidate_limit = 2; options.empty_to_null_ordering_compatible = true;
    auto top = make<e::TakeOrderedAndProjectExec>(5, c::SortOrder::Ordering{order}, e::TakeOrderedAndProjectExec::NamedList{alias, v}, source, 2, options);
    auto collect = make<e::CollectLimitExec>(5, source, 2);
    auto tail = make<e::CollectTailExec>(5, source);
    check(collect->output() == source->output() && tail->output() == source->output(), "Collect descriptors delegate child output");
    check(top->output()[0]->expr_id() == alias->expr_id() && top->output_ordering().size() == 1 &&
        top->output_ordering()[0]->child()->semantic_equals(*alias->to_attribute()), "SPARK-39890 TopK exposes ordering through projected alias");
    auto redundant_sort = make<e::SortExec>(c::SortOrder::Ordering{
        make<c::SortOrder>(alias->to_attribute(), c::SortDirection::ascending())}, true, top);
    check(make<e::RemoveRedundantSorts>()->apply(redundant_sort) == top, "alias-aware TopK lets existing rule remove redundant global Sort");
    check(top->expressions().size() == 3 && top->references().contains(*k) && top->references().contains(*v), "TopK ordinary expression traversal includes ordering and projection fields");
    check(make<e::RemoveRedundantSorts>(false)->apply(redundant_sort) == redundant_sort,
        "disabled sort removal preserves the legal unoptimized descriptor tree");
    auto mapped = cast<e::TakeOrderedAndProjectExec>(top->transform_expressions_down(
        [&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> { if (expression == k) return v; return {}; }));
    check(mapped && mapped->sort_order()[0]->child() == v && mapped->project_list()[0]->to_attribute()->expr_id() == alias->expr_id() &&
        mapped->child() == source && mapped->limit() == 5 && mapped->offset() == 2, "TopK rewrite updates both fields without changing child/bounds/alias identity");
    auto mapped_expected = make<e::TakeOrderedAndProjectExec>(5, mapped->sort_order(), mapped->project_list(), source, 2, options);
    check(mapped->fast_equals(*mapped_expected) && mapped->hash_code() == mapped_expected->hash_code(), "TopK expression copy retains original options and structural hash");
    auto changed_options = options; changed_options.candidate_limit = 1;
    auto different = make<e::TakeOrderedAndProjectExec>(5, top->sort_order(), top->project_list(), source, 2, changed_options);
    check(!top->fast_equals(*different) && top->hash_code() != different->hash_code(), "TopK immutable options participate in structural identity");
    auto changed_bound = make<e::TakeOrderedAndProjectExec>(6, top->sort_order(), top->project_list(), source, 2, options);
    auto changed_offset = make<e::TakeOrderedAndProjectExec>(5, top->sort_order(), top->project_list(), source, 1, options);
    auto changed_order = make<e::TakeOrderedAndProjectExec>(5,
        c::SortOrder::Ordering{make<c::SortOrder>(k, c::SortDirection::descending())}, top->project_list(), source, 2, options);
    check(!top->same_result(*changed_bound) && !top->same_result(*changed_offset) && !top->same_result(*changed_order),
        "TopK canonical identity retains bound, offset and ordering direction");
    auto replacement_source = make<Input>(Attributes{k, v});
    auto replaced = cast<e::TakeOrderedAndProjectExec>(top->with_new_children({
        make<e::LocalLimitExec>(10, replacement_source)}));
    check(replaced && replaced->limit() == 5 && replaced->offset() == 2 && replaced->sort_order() == top->sort_order() &&
        replaced->project_list() == top->project_list(), "TopK child replacement preserves all constructor fields");
    auto other_offset = make<e::CollectLimitExec>(5, source, 1);
    check(!collect->same_result(*other_offset), "Collect canonical identity retains offset");
    rejects([&] { make<e::CollectLimitExec>(-1, source); }, "CollectLimit requires");
    rejects([&] { make<e::CollectLimitExec>(-2, source, 1); }, "CollectLimit requires");
    rejects([&] { make<e::CollectTailExec>(-1, source); }, "CollectTail requires");
    d::DuckDB database(nullptr); d::Connection connection(database);
    for (PP node : std::vector<PP>{collect, tail, top}) {
        auto copied = node->clone();
        check(copied->fast_equals(*node) && copied->hash_code() == node->hash_code() && copied->id() != node->id() && copied->same_result(*node),
            "all special descriptors clone/canonicalize complete fields with fresh lifecycle");
        check(node->children().size() == 1 && node->children()[0] == source && source->output_partitioning()->num_partitions() == 3 &&
            bool(cast<c::SinglePartition>(node->output_partitioning())) &&
            bool(cast<c::UnspecifiedDistribution>(node->required_child_distribution()[0])), "special node retains multi-partition child and declares Single output without requiring full-input Gather");
        check(make<e::exchange::EnsureRequirements>()->apply(node) == node, "EnsureRequirements does not gather the entire special-node child");
        rejects([&] { node->execute(); }, "native RDD backend unavailable");
        int input_builds = 0;
        lemo::NativeTaskRegionOptions region; region.allocate_index = [] { return d::TableIndex(1000); };
        lemo::NativeTaskInputBinding binding{source, [&](d::Connection &, const lemo::NativeTaskIndexAllocator &) -> d::unique_ptr<d::LogicalOperator> {
            ++input_builds; throw std::logic_error("unsupported root must not build native input");
        }};
        rejects([&] { lemo::compile_native_task_region(connection, node, {binding}, region); }, "Unsupported physical node");
        check(input_builds == 0 && executions->value() == 0, "unsupported special execution fails before input construction/computation");
    }
}
void recursive_planning() {
    auto k = attribute("k"), v = attribute("v");
    auto relation = make<c::LocalRelation>(c::LogicalPlan::Attributes{k, v});
    auto sort = make<c::Sort>(c::SortOrder::Ordering{make<c::SortOrder>(k, c::SortDirection::ascending())}, true, relation);
    auto planner = make<Planner>();
    std::vector<LP> logicals{c::Limit::apply(integer(5), relation), make<c::Tail>(integer(5), relation), c::Limit::apply(integer(5), sort)};
    for (size_t i = 0; i < logicals.size(); ++i) {
        auto physical = e::QueryExecution::create_spark_plan(*planner, logicals[i]);
        check((i == 0 && bool(cast<e::CollectLimitExec>(physical))) ||
            (i == 1 && bool(cast<e::CollectTailExec>(physical))) ||
            (i == 2 && bool(cast<e::TakeOrderedAndProjectExec>(physical))), "real ReturnAnswer path selects all three special node identities");
        check(physical->logical_link() == logicals[i] && physical->output().size() == 2 &&
            physical->output()[0]->expr_id() == k->expr_id() && physical->output()[1]->expr_id() == v->expr_id(), "real planning preserves root logical link and output schema");
        check(!physical->exists([](const PP &node) { return bool(cast<e::PlanLater>(node)); }), "managed recursive planner resolves all PlanLater nodes");
        check(bool(cast<Input>(physical->children()[0])), "only LocalRelation leaf fixture supplies physical input");
    }
    auto middle = make<c::Filter>(c::Literal::true_literal(), c::Limit::apply(integer(5), sort));
    auto physical = e::QueryExecution::create_spark_plan(*planner, middle);
    auto filter = cast<e::FilterExec>(physical);
    check(filter && bool(cast<e::TakeOrderedAndProjectExec>(filter->child())), "TopK also appears below a real middle-plan Filter");
    auto wide=make<c::Literal>(d::Value::BIGINT(INT64_MAX));
    for (const LP &child : std::vector<LP>{relation,sort}) {
        for (const LP &logical : std::vector<LP>{c::Limit::apply(wide,child),
                make<c::Offset>(wide,child),c::Limit::apply(wide,make<c::Offset>(wide,child))}) {
            rejects([&] { planner->plan(logical).next(); },"No plan for");
            rejects([&] { e::QueryExecution::create_spark_plan(*planner,logical); },"No plan for");
        }
    }
    auto unsorted_middle = make<c::Filter>(c::Literal::true_literal(), c::Limit::apply(integer(5), relation));
    auto ordinary = planner->plan(unsorted_middle).next();
    auto ordinary_filter = cast<e::FilterExec>(ordinary);
    auto ordinary_global = ordinary_filter ? cast<e::GlobalLimitExec>(ordinary_filter->child()) : nullptr;
    check(ordinary_global && bool(cast<e::LocalLimitExec>(ordinary_global->child())),
        "non-root unsorted Limit falls through SpecialLimits to real BasicOperators Global/Local planning");
}
} // namespace

TEST(SparkSpecialLimits, StrategyShapes) {
    lemo::test::physical::owner_run([] {
        strategy_shapes();
    });
}

TEST(SparkSpecialLimits, NodeContracts) {
    lemo::test::physical::owner_run([] {
        node_contracts();
    });
}

TEST(SparkSpecialLimits, RecursivePlanning) {
    lemo::test::physical::owner_run([] {
        recursive_planning();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
