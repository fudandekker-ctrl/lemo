#include "gtest_runner.hpp"
#include "lemo/catalyst/optimizer/reorder_join.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include <algorithm>
#include <iostream>
#include <tuple>
namespace {
namespace c = lemo::catalyst; namespace d = duckdb;
using Plan = c::LogicalPlan::Ptr; using Expr = c::Expression::Ptr;
using Input = c::ReorderJoin::Input;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto attr(const char *name) { return planning_node<c::AttributeReference>(name, d::LogicalType::INTEGER); }
auto relation(c::LogicalPlan::Attributes output) { return planning_node<c::LocalRelation>(std::move(output)); }
auto join(Plan left, Plan right, c::JoinType::Ptr type = planning_node<c::Inner>(), std::optional<Expr> condition = {}) {
    return planning_node<c::Join>(std::move(left), std::move(right), std::move(type), std::move(condition));
}
Expr both(Expr a, Expr b) { return planning_node<c::And>(std::move(a), std::move(b)); }
Plan preserve_output(const Plan &original, Plan result) {
    const auto output = original->output();
    return planning_node<c::Project>(c::Project::ProjectList(output.begin(), output.end()), std::move(result));
}
void check_predicates(const Plan &result, const c::Expression::Children &expected) {
    c::Expression::Children actual;
    result->foreach([&](const Plan &node) {
        std::optional<Expr> condition;
        if (auto j = planning_cast<const c::Join>(node)) condition = j->condition();
        if (auto f = planning_cast<const c::Filter>(node)) condition = f->condition();
        if (condition) {
            auto parts = c::PredicateHelper::split_conjunctive_predicates(*condition);
            actual.insert(actual.end(), parts.begin(), parts.end());
        }
    });
    check(actual.size() == expected.size(), "reorder must neither drop nor duplicate predicate occurrences");
    for (const auto &condition : expected) {
        const auto it = std::find_if(actual.begin(), actual.end(), [&](const auto &candidate) { return candidate->fast_equals(*condition); });
        check(it != actual.end(), "reorder must retain each original predicate, including binding identity");
        actual.erase(it);
    }
}
struct Fixture {
    d::DuckDB database{nullptr}; d::Connection connection{database};
    lemo::CatalystExpressionCompiler compiler{connection, c::AttributeSeq({})};
    Expr eq(Expr a, Expr b) { return compiler.bind_equality(planning_node<c::EqualTo>(a, b)); }
};
void source_plans(Fixture &f) {
    auto a = attr("x.a"), b = attr("x.b"), xc = attr("x.c"), yd = attr("y.d"), za = attr("z.a"), zb = attr("z.b"), zc = attr("z.c");
    auto x = relation({a, b, xc}), y = relation({yd}), z = relation({za, zb, zc});
    auto xz = f.eq(b, zb), yz = f.eq(yd, za);
    for (bool cross : {false, true}) {
        c::JoinType::Ptr type = cross ? c::JoinType::Ptr(planning_node<c::Cross>()) : c::JoinType::Ptr(planning_node<c::Inner>());
        auto original = planning_node<c::Filter>(both(xz, yz), join(join(x, y, type), z, type));
        auto expected = preserve_output(original, join(join(x, z, type, xz), y, type, yz));
        auto result = planning_node<c::ReorderJoin>()->apply(original);
        check(result->fast_equals(*expected), "JoinOptimizationSuite ordinary/all-Cross fixture compares full plan, predicates, types and output projection");
        check(result->same_output(*original), "source output sequence is preserved after picking later right input");
        check_predicates(result, {xz, yz});
        check(planning_node<c::ReorderJoin>()->apply(result)->fast_equals(*result), "source position reorder is stable when every lower join already has a condition");
    }
    auto xza = f.eq(b, za);
    auto mixed = planning_node<c::Filter>(xza, join(join(x, y), z, planning_node<c::Cross>()));
    auto expected = preserve_output(mixed, join(join(x, z, planning_node<c::Cross>(), xza), y));
    check(planning_node<c::ReorderJoin>()->apply(mixed)->fast_equals(*expected), "mixed Inner then Cross source fixture preserves selected-right tag and resets joined tag");
    check(planning_node<c::ReorderJoin>()->apply(x) == x && planning_node<c::ReorderJoin>()->apply(join(x, y)) != nullptr, "pruning leaf and two-item guard remain valid");
    auto no_condition = join(join(x, y), z);
    check(planning_node<c::ReorderJoin>()->apply(no_condition) == no_condition, "three-item conditionless join is unchanged");
    auto two_items = planning_node<c::Filter>(xz, join(x, z));
    check(planning_node<c::ReorderJoin>()->apply(two_items) == two_items, "rule requires more than two inputs, independent of direct constructor helper");
    auto connected = join(join(x, y, planning_node<c::Inner>(), f.eq(a, yd)), z, planning_node<c::Inner>(), xz);
    check(planning_node<c::ReorderJoin>()->apply(connected)->fast_equals(*connected), "already connected positional ordering and predicates remain equal");
}
void predicate_and_identity_boundaries(Fixture &f) {
    auto a = attr("a"), b = attr("b"), cc = attr("c"), other = attr("outside");
    auto x = relation({a}), y = relation({b}), z = relation({cc});
    auto input = std::vector<Input>{{x, planning_node<c::Inner>()}, {y, planning_node<c::Inner>()}, {z, planning_node<c::Cross>()}};
    auto xz = f.eq(a, cc);
    auto exists = planning_node<c::Exists>(x);
    auto result = c::ReorderJoin::create_ordered_join(input, {xz, exists});
    auto filter = planning_cast<const c::Filter>(result);
    check(filter && filter->condition() == exists, "predicate subquery stays in Filter rather than Join");
    auto outer = planning_cast<const c::Join>(filter->child());
    auto lower = planning_cast<const c::Join>(outer->left());
    check(lower && lower->right() == y && planning_cast<const c::Cross>(outer->join_type()),
        "empty-reference Exists participates in source candidate choice even though it stays in Filter");
    check_predicates(result, {xz, exists});
    auto correlated = planning_node<c::Exists>(x, c::Expression::Children{cc});
    auto connected = c::ReorderJoin::create_ordered_join(input, {xz, correlated});
    const auto connected_filter = planning_cast<const c::Filter>(connected);
    const auto connected_outer = planning_cast<const c::Join>(connected_filter->child());
    const auto connected_lower = planning_cast<const c::Join>(connected_outer->left());
    check(connected_filter->condition() == correlated && connected_lower->right() == z &&
        planning_cast<const c::Cross>(connected_lower->join_type()), "referenced subquery does not falsely connect an unrelated candidate; correlated predicate still stays in Filter");
    check_predicates(connected, {xz, correlated});
    // An empty-reference predicate participates in finding a conditional input;
    // source does not discard it, even if a later input has a real equality.
    auto t = c::Literal::true_literal();
    auto with_constant = c::ReorderJoin::create_ordered_join(input, {xz, t});
    auto constant_outer = planning_cast<const c::Join>(with_constant);
    auto constant_lower = planning_cast<const c::Join>(constant_outer->left());
    check(constant_lower->right() == y && constant_lower->condition() == t, "constant with empty references keeps first candidate eligible");
    check_predicates(with_constant, {xz, t});
    // The two-item source terminal branch only checks canEvaluateWithinJoin;
    // reference validation belongs to Analyzer, not an added helper restriction.
    auto outside = f.eq(a, other);
    auto terminal = c::ReorderJoin::create_ordered_join({{x, planning_node<c::Inner>()}, {y, planning_node<c::Inner>()}}, {outside});
    check(planning_cast<const c::Join>(terminal)->condition() == outside, "terminal source branch has no new scope predicate");
    for (bool left_cross : {false, true}) for (bool right_cross : {false, true}) {
        auto type = [](bool cross) -> c::PlanningBorrow<const c::InnerLike> { return cross ? c::PlanningBorrow<const c::InnerLike>(planning_node<c::Cross>()) : c::PlanningBorrow<const c::InnerLike>(planning_node<c::Inner>()); };
        auto pair = c::ReorderJoin::create_ordered_join({{x, type(left_cross)}, {y, type(right_cross)}}, {});
        const auto j = planning_cast<const c::Join>(pair);
        check(bool(planning_cast<const c::Cross>(j->join_type())) == (left_cross || right_cross), "terminal Cross if either input tag is Cross");
    }
    auto same_shape_distinct_identity = relation({b});
    auto repeated = c::ReorderJoin::create_ordered_join({{x, planning_node<c::Inner>()}, {y, planning_node<c::Inner>()},
        {y, planning_node<c::Inner>()}, {same_shape_distinct_identity, planning_node<c::Inner>()}}, {f.eq(a, b)});
    const auto j = planning_cast<const c::Join>(repeated);
    check(j && j->right() == same_shape_distinct_identity && planning_cast<const c::Join>(j->left())->right() == y,
        "remove all reference-identical chosen right inputs but retain distinct structurally equal plan");
}
class Source final : public c::LeafNode {
private:
    using StoredOutput = c::FieldCodec<Attributes>::Stored;
    using StoredStats = c::FieldCodec<c::AttributeMap<c::ColumnStat>>::Stored;
    struct GCArgs {
        PreparedOrigin origin;
        PreparedChildren children;
        std::tuple<StoredOutput, int, StoredStats, int> fields;
    };
    friend struct c::NodeFactory<Source>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, Attributes output, int rows,
                          c::AttributeMap<c::ColumnStat> stats) {
        return {capture_origin(), prepare_children(access, {}),
            {c::FieldCodec<Attributes>::store(access, std::move(output)), rows,
             c::FieldCodec<c::AttributeMap<c::ColumnStat>>::store(access, std::move(stats)), 0}};
    }
    c::AttributeMap<c::ColumnStat> column_stats() const {
        auto access = c::CurrentAccess::get();
        return c::FieldRead<StoredStats>::read(access, fields_.get<2>());
    }
public:
    Source(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { LeafNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override {
        auto access = c::CurrentAccess::get();
        return c::FieldRead<StoredOutput>::read(access, fields_.get<0>());
    }
    c::Statistics stats(const c::StatisticsOptions &) const override {
        ++reads();
        return c::Statistics(100, c::BigInt(fields_.get<1>()), column_stats());
    }
    int &reads() const { return fields_.get<3>(); }
    std::string node_name() const override { return "ReorderSource"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override {
        return planning_node<Source>(output(), fields_.get<1>(), column_stats());
    }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({}); }
    bool same_parameters(const LogicalPlan &other) const override { return this == &other; }
    size_t parameter_hash() const override { return 0; }
private:
    mutable c::PlanningFields<StoredOutput, int, StoredStats, int> fields_;
};
void star_consumer(Fixture &f) {
    auto a = attr("fact1"), b = attr("fact2"), cc = attr("fact3"), d1 = attr("dim1"), d2 = attr("dim2"), d3 = attr("dim3");
    auto column = [](int count) { c::ColumnStat s; s.distinct_count = count; s.null_count = 0; return s; };
    auto fact = planning_node<Source>(c::LogicalPlan::Attributes{a,b,cc}, 6, c::AttributeMap<c::ColumnStat>({{a,column(3)},{b,column(3)},{cc,column(4)}}));
    auto dim1 = planning_node<Source>(c::LogicalPlan::Attributes{d1}, 4, c::AttributeMap<c::ColumnStat>({{d1,column(4)}}));
    auto dim2 = planning_node<Source>(c::LogicalPlan::Attributes{d2}, 3, c::AttributeMap<c::ColumnStat>({{d2,column(3)}}));
    auto dim3 = planning_node<Source>(c::LogicalPlan::Attributes{d3}, 5, c::AttributeMap<c::ColumnStat>({{d3,column(5)}}));
    auto c1 = f.eq(a,d1), c2 = f.eq(b,d2), c3 = f.eq(cc,d3), local = f.eq(d2,planning_node<c::Literal>(d::Value::INTEGER(2)));
    auto original = planning_node<c::Filter>(both(both(c2,c1),both(c3,local)), join(join(join(dim1,dim2),fact),dim3));
    c::ReorderJoinOptions options; options.star_schema_detection = true;
    auto result = planning_node<c::ReorderJoin>(options)->apply(original);
    auto expected = preserve_output(original, join(join(join(fact,dim2,planning_node<c::Inner>(),both(c2,local)),dim1,planning_node<c::Inner>(),c1),dim3,planning_node<c::Inner>(),c3));
    check(result->fast_equals(*expected) && result->same_output(*original), "real ReorderJoin consumes source star helper and restores original output ordering");
    check_predicates(result,{c1,c2,c3,local});
    fact->reads() = dim1->reads() = dim2->reads() = dim3->reads() = 0;
    options.star_schema.statistics.cbo_enabled = true;
    auto position = planning_node<c::ReorderJoin>(options)->apply(original);
    check(!position->fast_equals(*result) && fact->reads() == 0 && dim1->reads() == 0 && dim2->reads() == 0 && dim3->reads() == 0,
        "CBO enabled bypasses heuristic star helper and all of its statistics reads");
    check_predicates(position,{c1,c2,c3,local});
}

auto source(c::LogicalPlan::Attributes fields, int rows) {
    return planning_node<Source>(std::move(fields), rows, c::AttributeMap<c::ColumnStat>{});
}
void selective_input_before_range_join(Fixture &f) {
    auto a = attr("a"), b = attr("b"), x = attr("x"), k = attr("k");
    auto y = planning_node<c::AttributeReference>("y", d::LogicalType::BIGINT);
    auto left = source({a, x}, 100), right = source({b, y}, 1000), lookup = source({k}, 10);
    auto widened = f.compiler.bind_cast(planning_node<c::Cast>(x, d::LogicalType::BIGINT));
    Expr eq = f.eq(a,b), range = f.compiler.bind_comparison(planning_node<c::LessThan>(widened,y));
    auto edge = f.eq(x,k), predicate = f.eq(k,planning_node<c::Literal>(d::Value::INTEGER(2)));
    auto filtered = planning_node<c::Filter>(predicate,lookup);
    auto inner = planning_node<c::Inner>();
    auto original = join(join(left,right,inner,both(eq,range)),filtered,inner,edge);
    auto expected = preserve_output(original,join(join(left,filtered,inner,edge),right,inner,both(eq,range)));
    c::ReorderJoinOptions options;
    options.star_schema.statistics.cbo_enabled = true;
    auto rule = planning_node<c::ReorderJoin>(options);
    auto result = rule->apply(original);
    check(result->fast_equals(*expected) && result->same_output(*original),
        "apply the selective lookup before the larger mixed Join, restoring the original output");
    check_predicates(result,{eq,range,edge,predicate});
    check(rule->apply(result)->fast_equals(*result), "selective ordering must reach a fixed point");
    auto pair = join(left,right,inner,both(eq,range));
    auto pruned = planning_node<c::Project>(c::Project::ProjectList{x,a},pair);
    auto chain = join(pruned,filtered,inner,edge);
    auto pruned_result = rule->apply(chain);
    check(pruned_result->fast_equals(*preserve_output(chain,join(join(left,filtered,inner,edge),right,inner,both(eq,range)))) &&
          pruned_result->same_output(*chain), "pruning must not hide the mixed Join or expose dropped fields");
    check_predicates(pruned_result,{eq,range,edge,predicate});
    auto renamed = planning_node<c::Project>(c::Project::ProjectList{x,planning_node<c::Alias>(a,"renamed")},pair);
    auto opaque = join(renamed,filtered,inner,edge);
    check(rule->apply(opaque)->fast_equals(*opaque), "nontrivial projections remain opaque");
    auto text = planning_node<c::AttributeReference>("text", d::LogicalType::VARCHAR);
    auto risky_left = source({a,x,text},100);
    auto cast = f.compiler.bind_cast(planning_node<c::Cast>(text, d::LogicalType::BIGINT));
    auto risky = f.compiler.bind_comparison(planning_node<c::LessThan>(cast,y));
    auto risky_pair = join(risky_left,right,inner,both(eq,both(range,risky)));
    auto risky_chain = join(planning_node<c::Project>(c::Project::ProjectList{x,a},risky_pair),filtered,inner,edge);
    check(risky->deterministic() && risky->throwable() && rule->apply(risky_chain)->fast_equals(*risky_chain),
        "do not hide failing text casts by joining a selective input first");
    auto plain = join(join(left,right,inner,both(eq,range)),lookup,inner,edge);
    check(rule->apply(plain)->fast_equals(*plain), "do not advance an unfiltered lookup");
    auto equality_only = join(join(left,right,inner,eq),filtered,inner,edge);
    check(rule->apply(equality_only)->fast_equals(*equality_only), "ordinary equi joins keep positional order");
    check(planning_node<c::ReorderJoin>()->apply(original)->fast_equals(*original),
        "without statistics the original order is retained");
}

void selective_input_before_composite_join(Fixture &f) {
    auto a = attr("a"), b = attr("b"), x = attr("x"), y = attr("y"), z = attr("z");
    auto k = attr("k"), v = attr("v"), g = attr("g");
    auto left = source({a,x,z},1000), right = source({b,y},100), small = source({k,v},10);
    auto inner = planning_node<c::Inner>();
    auto ab = f.eq(a,b), xy = f.eq(y,x), edge = f.eq(k,a), ag = f.eq(a,g);
    auto keys = both(ab,xy);
    auto predicate = f.eq(v,planning_node<c::Literal>(d::Value::INTEGER(7)));
    auto filtered = planning_node<c::Filter>(predicate,small);
    auto grouped = planning_node<c::Aggregate>(c::LogicalPlan::Expressions{g},
        c::Aggregate::AggregateList{g},source({g},20));
    auto pair = join(left,right,inner,keys);
    auto cut = planning_node<c::Project>(c::Project::ProjectList{a,z},pair);
    auto original = join(join(cut,grouped,inner,ag),filtered,inner,edge);
    auto expected = preserve_output(original,
        join(join(join(left,filtered,inner,edge),right,inner,keys),grouped,inner,ag));
    c::ReorderJoinOptions options;
    options.star_schema.statistics.cbo_enabled = true;
    auto rule = planning_node<c::ReorderJoin>(options);
    auto result = rule->apply(original);
    check(result->fast_equals(*expected) && result->same_output(*original),
        "advance the filtered input across an opaque aggregate while restoring pruned output");
    check_predicates(result,{ab,xy,ag,edge,predicate});
    check(rule->apply(result)->fast_equals(*result), "composite join ordering must be stable");
    auto unchanged = [&](Plan plan, const char *message) {
        check(rule->apply(plan)->fast_equals(*plan),message);
    };
    unchanged(join(join(left,right,inner,both(ab,ab)),filtered,inner,edge), "duplicate equality is one key");
    unchanged(join(pair,filtered,inner,f.eq(z,k)), "unrelated key must not change ordering");
    unchanged(join(pair,filtered,inner,both(edge,f.eq(b,v))), "dependent lookup stays after both inputs");
    unchanged(join(pair,small,inner,edge), "do not advance an unfiltered input");
    unchanged(join(pair,planning_node<c::Filter>(planning_node<c::IsNotNull>(k),small),inner,edge),
        "null rejection alone is not selective");
    unchanged(join(pair,planning_node<c::Filter>(predicate,source({k,v},100)),inner,edge),
        "the lookup must be smaller than both sides");
    auto empty = relation({b,y});
    check(empty->stats(options.star_schema.statistics).row_count == 0, "empty input has a known size");
    unchanged(join(join(left,empty,inner,keys),filtered,inner,edge), "zero rows retain order");
    auto unknown = relation({b,y});
    options.star_schema.statistics.testing = true;
    options.star_schema.statistics.local_relation_row_count_in_tests = false;
    check(!unknown->stats(options.star_schema.statistics).row_count, "fixture must omit the row count");
    auto missing = join(join(left,unknown,inner,keys),filtered,inner,edge);
    check(planning_node<c::ReorderJoin>(options)->apply(missing)->fast_equals(*missing),
        "missing row count retains order");
    auto plain = join(pair,filtered,inner,edge);
    check(planning_node<c::ReorderJoin>()->apply(plain)->fast_equals(*plain), "CBO off retains order");
}
}

TEST(CatalystReorderJoin, SourcePlans) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        Fixture f;
        source_plans(f);
    });
    host.close();
}

TEST(CatalystReorderJoin, PredicateAndIdentityBoundaries) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        Fixture f;
        predicate_and_identity_boundaries(f);
    });
    host.close();
}

TEST(CatalystReorderJoin, SelectiveInputBeforeCompositeJoin) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        Fixture f;
        selective_input_before_composite_join(f);
    });
    host.close();
}

TEST(CatalystReorderJoin, StarConsumer) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        Fixture f;
        star_consumer(f);
        selective_input_before_range_join(f);
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
