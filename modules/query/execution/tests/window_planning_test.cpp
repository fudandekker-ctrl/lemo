#include "gtest_runner.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/execution/window/window_exec.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/execution/remove_redundant_window_group_limits.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include <duckdb.hpp>
#include <iostream>
#include "managed_physical_fixture.hpp"
// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// WindowExecBase/WindowExec/WindowGroupLimitExec, SparkStrategies:665-691,
// PhysicalWindow and RemoveRedundantWindowGroupLimitsSuite. Planning only;
// property leaves and rank fixture never evaluate data or implement SQL rank.
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace w = e::window;
using lemo::test::physical::make;
using lemo::test::physical::cast;
using PP = e::SparkPlan::Ptr;
using LP = c::LogicalPlan::Ptr;
using Attributes = e::SparkPlan::Attributes;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
template<class F> void rejects(F f) {
    try { f(); } catch (const std::logic_error &) { return; }
    throw std::runtime_error("expected explicit rejection");
}
class Input final : public e::LeafExecNode {
    using StoredAttributes = c::FieldCodec<Attributes>::Stored;
    using StoredOrdering = c::FieldCodec<c::SortOrder::Ordering>::Stored;
    struct GCArgs { GCBase base; std::tuple<StoredAttributes, cppgc::Member<const c::Partitioning>, StoredOrdering> fields; };
    friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attributes output, c::PartitioningPtr partitioning, c::SortOrder::Ordering ordering = {}) {
        return {prepare_base(access), {c::FieldCodec<Attributes>::store(access, output), access.member(partitioning), c::FieldCodec<c::SortOrder::Ordering>::store(access, ordering)}};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredAttributes>::read(access, fields_.get<0>()); }
    c::PartitioningPtr output_partitioning() const override { return c::CurrentAccess::get().local(fields_.get<1>()); }
    c::SortOrder::Ordering output_ordering() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOrdering>::read(access, fields_.get<2>()); }
    std::string node_name() const override { return "WindowInputFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { auto attributes = output(); return {attributes.begin(), attributes.end()}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "fixture is leaf"); return make<Input>(output(), output_partitioning(), output_ordering()); }
    Ptr copy_with_expressions(Expressions expressions) const override { Attributes attributes;
        for (const auto &expression : expressions) { auto attribute = cast<c::Attribute>(expression); check(bool(attribute), "fixture output remains an Attribute"); attributes.push_back(attribute); }
        return make<Input>(attributes, output_partitioning(), output_ordering()); }
    bool same_parameters(const e::SparkPlan &other) const override {
        const auto &input = static_cast<const Input &>(other);
        const auto attributes = output(), theirs = input.output();
        if (output_partitioning() != input.output_partitioning() || output_ordering() != input.output_ordering() || attributes.size() != theirs.size()) return false;
        for (size_t i = 0; i < attributes.size(); ++i) if (!attributes[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t result = 0; for (const auto &a : output()) result = result * 31 + a->hash_code(); return result; }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("fixture cannot compute"); }
private:
    c::PlanningFields<StoredAttributes, cppgc::Member<const c::Partitioning>, StoredOrdering> fields_;
};
// A typed, unevaluable descriptor stands in for native Rank. It deliberately
// provides no rank kernel, aggregate state, row comparison or evaluator.
class RankFixture final : public c::UnevaluableExpression<c::LeafExpression>, public c::RankLike {
    using Base = c::UnevaluableExpression<c::LeafExpression>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<bool> fields; };
    friend struct c::NodeFactory<RankFixture>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, bool python = false) { return {capture_origin(), prepare_children(access, {}), {python}}; }
public:
    RankFixture(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); c::RankLike::Trace(visitor); fields_.Trace(visitor); }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    bool nullable() const override { return false; }
    e::PlanningBorrow<const c::RankLike> with_order(const Children &) const override { return make<RankFixture>(fields_.get<0>()); }
    std::string node_name() const override { return "RankDescriptionFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children) const override { return make<RankFixture>(fields_.get<0>()); }
    bool same_parameters(const c::Expression &e) const override { return fields_.get<0>() == static_cast<const RankFixture &>(e).fields_.get<0>(); }
    size_t parameter_hash() const override { return fields_.get<0>(); }
    std::vector<c::TreePattern> node_patterns() const override {
        return fields_.get<0>() ? std::vector<c::TreePattern>{c::TreePattern::PYTHON_UDF} : std::vector<c::TreePattern>{};
    }
private:
    c::PlanningFields<bool> fields_;
};
auto attribute(const char *name) { return make<c::AttributeReference>(name, duckdb::LogicalType::INTEGER); }
c::SortOrder::Ordering order(const c::Expression::Ptr &key) {
    return {make<c::SortOrder>(key, c::SortDirection::descending())};
}
auto named_window(const c::Expression::Ptr &key) {
    auto rank = make<RankFixture>();
    auto spec = make<c::WindowSpecDefinition>(c::Expression::Children{key}, order(key), rank->frame());
    return make<c::Alias>(make<c::WindowExpression>(rank, spec), "rank");
}
class RelationStrategy final : public e::SparkStrategy {
    struct GCArgs {};
    friend struct c::NodeFactory<RelationStrategy>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    RelationStrategy(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : e::SparkStrategy(access) {}
    Candidates apply(const LP &plan) const override {
        if (!bool(cast<c::LocalRelation>(plan))) return {};
        return {make<Input>(plan->output(), make<c::RoundRobinPartitioning>(3))};
    }
};
class Planner final : public e::SparkPlanner {
    struct GCArgs {};
    friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Planner(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : e::SparkPlanner(access) {}
    std::vector<StrategyPtr> strategies() const override {
        return {make<e::Window>(), make<e::WindowGroupLimit>(), make<RelationStrategy>()};
    }
};
void logical_and_planner() {
    auto key = attribute("k");
    auto relation = make<c::LocalRelation>(Attributes{key});
    auto rank = make<RankFixture>();
    auto limit = make<c::WindowGroupLimit>(c::Expression::Children{key}, order(key), rank, 3, relation);
    check(limit->output() == relation->output() && limit->max_rows() == relation->max_rows() &&
        limit->max_rows_per_partition() == relation->max_rows_per_partition(), "LP delegates child row bounds and output");
    check(limit->tree_pattern_bits().contains_pattern(c::TreePattern::WINDOW_GROUP_LIMIT), "LP has original group-limit tree pattern");
    auto copy = limit->clone();
    check(copy->fast_equals(*limit) && copy->hash_code() == limit->hash_code(), "LP copy keeps complete expression/scalar fields");
    rejects([&] { make<c::WindowGroupLimit>(c::Expression::Children{}, c::SortOrder::Ordering{}, rank, 3, relation); });
    rejects([&] { make<c::WindowGroupLimit>(c::Expression::Children{}, order(key), rank, 0, relation); });
    auto window = make<c::Window>(c::Window::WindowExpressions{named_window(key)},
        c::Expression::Children{key}, order(key), limit);
    auto extracted = c::PhysicalWindow::unapply(window);
    check(extracted && extracted->child == limit && extracted->window_function_type == c::WindowFunctionType::SQL,
        "PhysicalWindow exposes SQL classification and original child");
    check(!c::PhysicalWindow::unapply(relation), "PhysicalWindow leaves other LPs unmatched");
    try {
        c::PhysicalWindow::unapply(make<c::Window>(c::Window::WindowExpressions{}, c::Expression::Children{}, order(key), relation));
        throw std::runtime_error("empty Window must fail");
    } catch (const c::AnalysisException &error) {
        check(error.condition == "_LEGACY_ERROR_TEMP_1213" && error.parameters.count("expr"), "source empty Window error identity");
    }
    rejects([&] { c::PhysicalWindow::unapply(make<c::Window>(
        c::Window::WindowExpressions{make<c::Alias>(make<RankFixture>(true), "python")},
        c::Expression::Children{}, order(key), relation)); });
    auto planner = make<Planner>();
    auto candidates = planner->plan(window);
    auto physical = candidates.next();
    auto win = cast<w::WindowExec>(physical);
    check(bool(win) && win->output().size() == 2, "real QueryPlanner recursively selects Window");
    auto final = cast<w::WindowGroupLimitExec>(win->child());
    check(final && final->mode() == w::WindowGroupLimitMode::Final, "strategy builds Final above Partial");
    auto partial = cast<w::WindowGroupLimitExec>(final->child());
    check(partial && partial->mode() == w::WindowGroupLimitMode::Partial && bool(cast<Input>(partial->child())),
        "real PlanLater is replaced through two-stage child chain");
    check(make<e::Window>()->apply(limit).empty() && make<e::WindowGroupLimit>()->apply(window).empty(), "strategies leave other nodes unmatched");
}
void physical_requirements() {
    auto key = attribute("k"), replacement = attribute("replacement");
    auto rank = make<RankFixture>();
    auto source = make<Input>(Attributes{key}, make<c::RoundRobinPartitioning>(3), order(key));
    auto win = make<w::WindowExec>(c::Window::WindowExpressions{named_window(key)}, c::Expression::Children{key}, order(key), source);
    auto partial = make<w::WindowGroupLimitExec>(c::Expression::Children{key}, order(key), rank, 3, w::WindowGroupLimitMode::Partial, source);
    auto final = make<w::WindowGroupLimitExec>(c::Expression::Children{key}, order(key), rank, 3, w::WindowGroupLimitMode::Final, partial);
    check(bool(cast<c::ClusteredDistribution>(win->required_child_distribution()[0])) &&
        bool(cast<c::UnspecifiedDistribution>(partial->required_child_distribution()[0])), "grouped Window clustered; Partial stays distributed");
    auto required = win->required_child_ordering()[0];
    check(required.size() == 2 && required[0]->direction() == c::SortDirection::ascending() &&
        required[1]->direction() == c::SortDirection::descending(), "partition ASC precedes source explicit ordering");
    for (PP node : std::vector<PP>{win, partial, final}) {
        check(node->output_partitioning()->num_partitions() == 3 && node->output_ordering()[0]->fast_equals(*order(key)[0]),
            "output retains child parallelism and ordering");
        rejects([&] { node->execute(); });
        auto cloned = node->clone();
        check(cloned->fast_equals(*node) && cloned->hash_code() == node->hash_code() && cloned->id() != node->id(), "PP clone retains identity fields with fresh runtime");
        auto mapped = node->transform_expressions_down([&](const c::Expression::Ptr &e) -> std::optional<c::Expression::Ptr> {
            return e->fast_equals(*key) ? std::optional<c::Expression::Ptr>(replacement) : std::nullopt;
        });
        check(mapped->references().contains(*replacement) && !mapped->references().contains(*key), "expression rewriting traverses window fields");
    }
    auto prepared = make<e::exchange::EnsureRequirements>()->apply(final);
    check(e::exchange::ValidateRequirements::validate(*prepared) && prepared->output_partitioning()->num_partitions() > 1,
        "real EnsureRequirements repairs grouped two-stage plan without Single partition");
    check(make<e::RemoveRedundantWindowGroupLimits>()->apply(final) == final, "unclustered input retains Partial");
    auto clustered = make<Input>(Attributes{key}, make<c::HashPartitioning>(c::Expression::Children{key}, 4));
    auto ready = final->with_new_children({partial->with_new_children({clustered})});
    check(make<e::RemoveRedundantWindowGroupLimits>(false)->apply(ready) == ready, "disabled optional cleanup preserves original two-stage plan");
    check(e::exchange::ValidateRequirements::validate(*make<e::exchange::EnsureRequirements>()->apply(ready)),
        "required preparation remains legal with optional cleanup disabled");
    auto cleaned = make<e::RemoveRedundantWindowGroupLimits>()->apply(ready);
    check(cleaned->children()[0] == clustered && cleaned->output_partitioning()->num_partitions() == 4, "source suite grouped case removes redundant Partial");
    auto global_window = make<w::WindowExec>(c::Window::WindowExpressions{named_window(key)},
        c::Expression::Children{}, order(key), source);
    check(bool(cast<c::AllTuples>(global_window->required_child_distribution()[0])),
        "ordinary global Window alone requires AllTuples");
    auto global_partial = make<w::WindowGroupLimitExec>(c::Expression::Children{}, order(key), rank, 3, w::WindowGroupLimitMode::Partial, source);
    auto global = make<w::WindowGroupLimitExec>(c::Expression::Children{}, order(key), rank, 3, w::WindowGroupLimitMode::Final, global_partial);
    check(bool(cast<c::AllTuples>(global->required_child_distribution()[0])) &&
        make<e::RemoveRedundantWindowGroupLimits>()->apply(global) == global, "source suite global case retains both stages before Single exchange");
    auto global_prepared = make<e::exchange::EnsureRequirements>()->apply(global);
    check(e::exchange::ValidateRequirements::validate(*global_prepared) && global_prepared->output_partitioning()->num_partitions() == 1,
        "global ranking alone requires Single distribution");
    auto single = make<Input>(Attributes{key}, c::SinglePartition::instance());
    auto global_ready = global->with_new_children({global_partial->with_new_children({single})});
    check(make<e::RemoveRedundantWindowGroupLimits>()->apply(global_ready)->children()[0] == single, "single input permits global Partial removal");
}
} // namespace

TEST(SparkWindowPlanning, LogicalAndPlanner) {
    lemo::test::physical::owner_run([] {
        logical_and_planner();
    });
}

TEST(SparkWindowPlanning, PhysicalRequirements) {
    lemo::test::physical::owner_run([] {
        physical_requirements();
    });
}

TEST(SparkWindowPlanning, GlobalNtilePhaseMetadataAndCopyBoundaries) {
    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    lemo::test::physical::owner_run([&] {
        auto key=attribute("k"), replacement=attribute("replacement");
        const auto orders=order(key);
        auto source=make<Input>(Attributes{key},make<c::HashPartitioning>(c::Expression::Children{key},3),orders);
        auto call=lemo::bind_native_ranking_window(connection,
            make<c::NTile>(make<c::Literal>(duckdb::Value::INTEGER(3))));
        auto frame=make<c::SpecifiedWindowFrame>(c::RowFrame,make<c::UnboundedPreceding>(),make<c::CurrentRow>());
        auto spec=make<c::WindowSpecDefinition>(c::Expression::Children{},orders,frame);
        auto named=make<c::Alias>(make<c::WindowExpression>(call,spec),"bucket");
        const w::WindowExec::NamedList windows{named};
        auto phased=make<w::WindowExec>(windows,c::Expression::Children{},orders,source,false,true);
        auto ordinary=make<w::WindowExec>(windows,c::Expression::Children{},orders,source,false,false);
        EXPECT_TRUE(phased->uses_global_ntile_phases());
        EXPECT_FALSE(ordinary->uses_global_ntile_phases());
        EXPECT_FALSE(phased->fast_equals(*ordinary));
        auto required=cast<c::OrderedDistribution>(phased->required_child_distribution().at(0));
        ASSERT_TRUE(required);
        EXPECT_TRUE(required->ordering().front()->fast_equals(*orders.front()));
        EXPECT_TRUE(phased->required_child_ordering().front().front()->fast_equals(*orders.front()));
        EXPECT_TRUE(phased->output_ordering().empty());
        EXPECT_TRUE(cast<c::UnknownPartitioning>(phased->output_partitioning()));
        EXPECT_EQ(phased->output_partitioning()->num_partitions(),3);
        EXPECT_TRUE(cast<c::AllTuples>(ordinary->required_child_distribution().front()));
        EXPECT_EQ(ordinary->output_partitioning(),source->output_partitioning());
        EXPECT_TRUE(ordinary->output_ordering().front()->fast_equals(*orders.front()));
        auto alternate=make<Input>(Attributes{key},make<c::RoundRobinPartitioning>(5),orders);
        auto copied=cast<w::WindowExec>(phased->with_new_children({alternate}));
        ASSERT_TRUE(copied); EXPECT_TRUE(copied->uses_global_ntile_phases());
        EXPECT_EQ(copied->child(),alternate);
        EXPECT_EQ(copied->output_partitioning()->num_partitions(),5);
        EXPECT_TRUE(cast<c::UnknownPartitioning>(copied->output_partitioning()));
        auto cloned=cast<w::WindowExec>(phased->clone());
        ASSERT_TRUE(cloned); EXPECT_TRUE(cloned->uses_global_ntile_phases());
        EXPECT_TRUE(cloned->fast_equals(*phased)); EXPECT_EQ(cloned->hash_code(),phased->hash_code());
        auto rewritten=cast<w::WindowExec>(phased->transform_expressions_down(
            [&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
                if (expression->fast_equals(*key)) return replacement;
                return {};
            }));
        ASSERT_TRUE(rewritten); EXPECT_TRUE(rewritten->uses_global_ntile_phases());
        EXPECT_EQ(rewritten->order_spec().front()->child(),replacement);
        EXPECT_TRUE(rewritten->references().contains(*replacement));
        EXPECT_FALSE(rewritten->references().contains(*key));
        EXPECT_THROW(make<w::WindowExec>(w::WindowExec::NamedList{},c::Expression::Children{},orders,source,false,true),std::invalid_argument);
        EXPECT_THROW(make<w::WindowExec>(windows,c::Expression::Children{},c::SortOrder::Ordering{},source,false,true),std::invalid_argument);
        EXPECT_THROW(make<w::WindowExec>(windows,c::Expression::Children{key},orders,source,false,true),std::invalid_argument);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
