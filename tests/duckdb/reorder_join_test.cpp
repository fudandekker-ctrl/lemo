#include "cspark/catalyst/optimizer/reorder_join.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
namespace c = cspark::catalyst; namespace d = duckdb;
using Plan = c::LogicalPlan::Ptr; using Expr = c::Expression::Ptr;
using Input = c::ReorderJoin::Input;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto attr(const char *name) { return std::make_shared<c::AttributeReference>(name, d::LogicalType::INTEGER); }
auto relation(c::LogicalPlan::Attributes output) { return std::make_shared<c::LocalRelation>(std::move(output)); }
auto join(Plan left, Plan right, c::JoinType::Ptr type = std::make_shared<c::Inner>(), std::optional<Expr> condition = {}) {
    return std::make_shared<c::Join>(std::move(left), std::move(right), std::move(type), std::move(condition));
}
Expr both(Expr a, Expr b) { return std::make_shared<c::And>(std::move(a), std::move(b)); }
Plan preserve_output(const Plan &original, Plan result) {
    const auto output = original->output();
    return std::make_shared<c::Project>(c::Project::ProjectList(output.begin(), output.end()), std::move(result));
}
void check_predicates(const Plan &result, const c::Expression::Children &expected) {
    c::Expression::Children actual;
    result->foreach([&](const Plan &node) {
        std::optional<Expr> condition;
        if (auto j = dynamic_cast<const c::Join *>(node.get())) condition = j->condition();
        if (auto f = dynamic_cast<const c::Filter *>(node.get())) condition = f->condition();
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
    cspark::CatalystExpressionCompiler compiler{connection, c::AttributeSeq({})};
    Expr eq(Expr a, Expr b) { return compiler.bind_equality(std::make_shared<c::EqualTo>(a, b)); }
};
void source_plans(Fixture &f) {
    auto a = attr("x.a"), b = attr("x.b"), xc = attr("x.c"), yd = attr("y.d"), za = attr("z.a"), zb = attr("z.b"), zc = attr("z.c");
    auto x = relation({a, b, xc}), y = relation({yd}), z = relation({za, zb, zc});
    auto xz = f.eq(b, zb), yz = f.eq(yd, za);
    for (bool cross : {false, true}) {
        c::JoinType::Ptr type = cross ? c::JoinType::Ptr(std::make_shared<c::Cross>()) : c::JoinType::Ptr(std::make_shared<c::Inner>());
        auto original = std::make_shared<c::Filter>(both(xz, yz), join(join(x, y, type), z, type));
        auto expected = preserve_output(original, join(join(x, z, type, xz), y, type, yz));
        auto result = c::ReorderJoin().apply(original);
        check(result->fast_equals(*expected), "JoinOptimizationSuite ordinary/all-Cross fixture compares full plan, predicates, types and output projection");
        check(result->same_output(*original), "source output sequence is preserved after picking later right input");
        check_predicates(result, {xz, yz});
        check(c::ReorderJoin().apply(result)->fast_equals(*result), "source position reorder is stable when every lower join already has a condition");
    }
    auto xza = f.eq(b, za);
    auto mixed = std::make_shared<c::Filter>(xza, join(join(x, y), z, std::make_shared<c::Cross>()));
    auto expected = preserve_output(mixed, join(join(x, z, std::make_shared<c::Cross>(), xza), y));
    check(c::ReorderJoin().apply(mixed)->fast_equals(*expected), "mixed Inner then Cross source fixture preserves selected-right tag and resets joined tag");
    check(c::ReorderJoin().apply(x) == x && c::ReorderJoin().apply(join(x, y)) != nullptr, "pruning leaf and two-item guard remain valid");
    auto no_condition = join(join(x, y), z);
    check(c::ReorderJoin().apply(no_condition) == no_condition, "three-item conditionless join is unchanged");
    auto two_items = std::make_shared<c::Filter>(xz, join(x, z));
    check(c::ReorderJoin().apply(two_items) == two_items, "rule requires more than two inputs, independent of direct constructor helper");
    auto connected = join(join(x, y, std::make_shared<c::Inner>(), f.eq(a, yd)), z, std::make_shared<c::Inner>(), xz);
    check(c::ReorderJoin().apply(connected)->fast_equals(*connected), "already connected positional ordering and predicates remain equal");
}
void predicate_and_identity_boundaries(Fixture &f) {
    auto a = attr("a"), b = attr("b"), cc = attr("c"), other = attr("outside");
    auto x = relation({a}), y = relation({b}), z = relation({cc});
    auto input = std::vector<Input>{{x, std::make_shared<c::Inner>()}, {y, std::make_shared<c::Inner>()}, {z, std::make_shared<c::Cross>()}};
    auto xz = f.eq(a, cc);
    auto exists = std::make_shared<c::Exists>(x);
    auto result = c::ReorderJoin::create_ordered_join(input, {xz, exists});
    auto filter = dynamic_cast<const c::Filter *>(result.get());
    check(filter && filter->condition() == exists, "predicate subquery stays in Filter rather than Join");
    auto outer = dynamic_cast<const c::Join *>(filter->child().get());
    auto lower = dynamic_cast<const c::Join *>(outer->left().get());
    check(lower && lower->right() == y && dynamic_cast<const c::Cross *>(outer->join_type().get()),
        "empty-reference Exists participates in source candidate choice even though it stays in Filter");
    check_predicates(result, {xz, exists});
    auto correlated = std::make_shared<c::Exists>(x, c::Expression::Children{cc});
    auto connected = c::ReorderJoin::create_ordered_join(input, {xz, correlated});
    const auto *connected_filter = dynamic_cast<const c::Filter *>(connected.get());
    const auto *connected_outer = dynamic_cast<const c::Join *>(connected_filter->child().get());
    const auto *connected_lower = dynamic_cast<const c::Join *>(connected_outer->left().get());
    check(connected_filter->condition() == correlated && connected_lower->right() == z &&
        dynamic_cast<const c::Cross *>(connected_lower->join_type().get()), "referenced subquery does not falsely connect an unrelated candidate; correlated predicate still stays in Filter");
    check_predicates(connected, {xz, correlated});
    // An empty-reference predicate participates in finding a conditional input;
    // source does not discard it, even if a later input has a real equality.
    auto t = c::Literal::true_literal();
    auto with_constant = c::ReorderJoin::create_ordered_join(input, {xz, t});
    auto constant_outer = dynamic_cast<const c::Join *>(with_constant.get());
    auto constant_lower = dynamic_cast<const c::Join *>(constant_outer->left().get());
    check(constant_lower->right() == y && constant_lower->condition() == t, "constant with empty references keeps first candidate eligible");
    check_predicates(with_constant, {xz, t});
    // The two-item source terminal branch only checks canEvaluateWithinJoin;
    // reference validation belongs to Analyzer, not an added helper restriction.
    auto outside = f.eq(a, other);
    auto terminal = c::ReorderJoin::create_ordered_join({{x, std::make_shared<c::Inner>()}, {y, std::make_shared<c::Inner>()}}, {outside});
    check(dynamic_cast<const c::Join *>(terminal.get())->condition() == outside, "terminal source branch has no new scope predicate");
    for (bool left_cross : {false, true}) for (bool right_cross : {false, true}) {
        auto type = [](bool cross) -> std::shared_ptr<const c::InnerLike> { return cross ? std::shared_ptr<const c::InnerLike>(std::make_shared<c::Cross>()) : std::shared_ptr<const c::InnerLike>(std::make_shared<c::Inner>()); };
        auto pair = c::ReorderJoin::create_ordered_join({{x, type(left_cross)}, {y, type(right_cross)}}, {});
        const auto *j = dynamic_cast<const c::Join *>(pair.get());
        check(bool(dynamic_cast<const c::Cross *>(j->join_type().get())) == (left_cross || right_cross), "terminal Cross if either input tag is Cross");
    }
    auto same_shape_distinct_identity = relation({b});
    auto repeated = c::ReorderJoin::create_ordered_join({{x, std::make_shared<c::Inner>()}, {y, std::make_shared<c::Inner>()},
        {y, std::make_shared<c::Inner>()}, {same_shape_distinct_identity, std::make_shared<c::Inner>()}}, {f.eq(a, b)});
    const auto *j = dynamic_cast<const c::Join *>(repeated.get());
    check(j && j->right() == same_shape_distinct_identity && dynamic_cast<const c::Join *>(j->left().get())->right() == y,
        "remove all reference-identical chosen right inputs but retain distinct structurally equal plan");
}
class Source final : public c::LeafNode {
public:
    Source(Attributes output, int rows, c::AttributeMap<c::ColumnStat> stats) : output_(std::move(output)), rows_(rows), stats_(std::move(stats)) {}
    Attributes output() const override { return output_; }
    c::Statistics stats(const c::StatisticsOptions &) const override { ++reads; return c::Statistics(100, c::BigInt(rows_), stats_); }
    mutable int reads = 0;
    std::string node_name() const override { return "ReorderSource"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override { return std::make_shared<Source>(output_, rows_, stats_); }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({}); }
    bool same_parameters(const LogicalPlan &other) const override { return this == &other; }
    size_t parameter_hash() const override { return 0; }
private: const Attributes output_; const int rows_; const c::AttributeMap<c::ColumnStat> stats_;
};
void star_consumer(Fixture &f) {
    auto a = attr("fact1"), b = attr("fact2"), cc = attr("fact3"), d1 = attr("dim1"), d2 = attr("dim2"), d3 = attr("dim3");
    auto column = [](int count) { c::ColumnStat s; s.distinct_count = count; s.null_count = 0; return s; };
    auto fact = std::make_shared<Source>(c::LogicalPlan::Attributes{a,b,cc}, 6, c::AttributeMap<c::ColumnStat>({{a,column(3)},{b,column(3)},{cc,column(4)}}));
    auto dim1 = std::make_shared<Source>(c::LogicalPlan::Attributes{d1}, 4, c::AttributeMap<c::ColumnStat>({{d1,column(4)}}));
    auto dim2 = std::make_shared<Source>(c::LogicalPlan::Attributes{d2}, 3, c::AttributeMap<c::ColumnStat>({{d2,column(3)}}));
    auto dim3 = std::make_shared<Source>(c::LogicalPlan::Attributes{d3}, 5, c::AttributeMap<c::ColumnStat>({{d3,column(5)}}));
    auto c1 = f.eq(a,d1), c2 = f.eq(b,d2), c3 = f.eq(cc,d3), local = f.eq(d2,std::make_shared<c::Literal>(d::Value::INTEGER(2)));
    auto original = std::make_shared<c::Filter>(both(both(c2,c1),both(c3,local)), join(join(join(dim1,dim2),fact),dim3));
    c::ReorderJoinOptions options; options.star_schema_detection = true;
    auto result = c::ReorderJoin(options).apply(original);
    auto expected = preserve_output(original, join(join(join(fact,dim2,std::make_shared<c::Inner>(),both(c2,local)),dim1,std::make_shared<c::Inner>(),c1),dim3,std::make_shared<c::Inner>(),c3));
    check(result->fast_equals(*expected) && result->same_output(*original), "real ReorderJoin consumes source star helper and restores original output ordering");
    check_predicates(result,{c1,c2,c3,local});
    fact->reads = dim1->reads = dim2->reads = dim3->reads = 0;
    options.star_schema.statistics.cbo_enabled = true;
    auto position = c::ReorderJoin(options).apply(original);
    check(!position->fast_equals(*result) && fact->reads == 0 && dim1->reads == 0 && dim2->reads == 0 && dim3->reads == 0,
        "CBO enabled bypasses heuristic star helper and all of its statistics reads");
    check_predicates(position,{c1,c2,c3,local});
}
}
int main() {
    try { Fixture f; source_plans(f); predicate_and_identity_boundaries(f); star_consumer(f);
        std::cout << "ReorderJoin source topology, exact predicates/Cross/output, subquery Filter and star consumer passed\n"; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
