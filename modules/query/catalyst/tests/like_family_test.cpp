#include "gtest_runner.hpp"
// Planning contracts adapted from Spark 4.0.1, commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e: regexpExpressions.scala,
// RegexpExpressionsSuite and LikeSimplificationSuite. No LIKE value evaluator
// or simplification rule is implemented or qualified by these tests.
#include "lemo/catalyst/expressions/regexp_expressions.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"
#include <type_traits>

namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class Action> void rejects(Action action, const std::string &message = {}) {
    try { action(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected rejection: " + message);
}
Expression::Ptr text(const std::string &value) { return planning_node<Literal>(d::Value(value)); }
static_assert(std::is_convertible_v<Like *, Expression *>);
static_assert(std::is_base_of_v<BinaryExpression, StringRegexExpression>);
static_assert(std::is_base_of_v<StringRegexExpression, Like>);
static_assert(std::is_base_of_v<ImplicitCastInputTypes, StringRegexExpression>);
static_assert(std::is_base_of_v<ImplicitCastInputTypes, MultiLikeBase>);
static_assert(std::is_base_of_v<UnaryExpression, MultiLikeBase>);
static_assert(std::is_base_of_v<LikeAllBase, LikeAll>);
static_assert(std::is_base_of_v<LikeAllBase, NotLikeAll>);
static_assert(std::is_base_of_v<LikeAnyBase, LikeAny>);
static_assert(std::is_base_of_v<LikeAnyBase, NotLikeAny>);
static_assert(std::is_convertible_v<NotLikeAny *, Expression *>);

void binary_contracts() {
    auto input = planning_node<AttributeReference>("same", d::LogicalType::VARCHAR, false);
    auto pattern = planning_node<AttributeReference>("same", d::LogicalType::VARCHAR, false);
    auto like = planning_node<Like>(input, pattern);
    check(dynamic_cast<const PredicateMarker *>(like.operator->()) && like->children().size() == 2,
          "Like has binary Predicate identity");
    check(like->left() == input && like->right() == pattern && like->escape_char() == u'\\',
          "binary child order and default escape");
    check(like->references().size() == 2 && like->references().contains(*input) &&
          like->references().contains(*pattern), "references retain distinct ExprIds with duplicate names");
    check(like->data_type() == d::LogicalType::BOOLEAN && !like->nullable() &&
          like->null_intolerant() && like->throwable() && !like->foldable(), "binary planning facts");
    check(like->input_types().size() == 2 && like->check_input_data_types().is_success() && like->resolved(),
          "two VARCHAR inputs resolve");
    auto integer = planning_node<Literal>(d::Value::INTEGER(1));
    check(planning_node<Like>(integer, pattern)->check_input_data_types().is_failure() &&
          planning_node<Like>(input, integer)->check_input_data_types().is_failure(),
          "each input requires native string type before implicit casting");
    auto nil = planning_node<Literal>(d::Value(d::LogicalType::VARCHAR));
    check(planning_node<Like>(nil, text(""))->nullable() &&
          planning_node<Like>(text(""), nil)->nullable(), "typed NULL is retained on either side");
    check(like->tree_pattern_bits().contains_pattern(TreePattern::LIKE_FAMLIY), "source LIKE_FAMLIY tag");
    rejects([&] { like->with_new_children({input}); });
    rejects([&] { like->with_new_children({input, pattern, input}); });
    Origin origin; origin.line = 19;
    auto custom = CurrentOrigin::with_origin(origin, [&] { return planning_node<Like>(input, pattern, u'#'); });
    const TreeNodeTag<std::string> tag{"like-contract"};
    custom->set_tag_value(tag, std::string("kept"));
    auto rewritten = planning_cast<const Like>(custom->transform_up(
        [&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
            if (node == pattern) return text("abc#%");
            return {};
        }));
    check(rewritten && rewritten->escape_char() == u'#' && rewritten->left() == input &&
          rewritten->references().size() == 1 && rewritten->origin().line == 19 &&
          rewritten->get_tag_value(tag) == "kept", "tree rewrite preserves escape, origin and tags");
    check(custom->clone()->fast_equals(*custom) && custom->clone()->hash_code() == custom->hash_code() &&
          custom->clone()->semantic_equals(*custom), "clone preserves all binary identity fields");
    check(!custom->fast_equals(*like) && !custom->semantic_equals(*like), "escape is semantic identity");
    check(like->sql() == input->sql() + " LIKE " + pattern->sql() &&
          custom->sql() == input->sql() + " LIKE " + pattern->sql() + " ESCAPE '#'", "SQL default/custom escape");
    check(custom->simple_string().find("ESCAPE '#'") != std::string::npos &&
          custom->to_json() != like->to_json() && custom->as_code() != like->as_code(), "display forms retain escape");
    for (char16_t escape : {char16_t(0), char16_t(0x20ac), char16_t(0xd800), char16_t(0xffff)}) {
        auto unicode = planning_node<Like>(input, pattern, escape);
        auto copy = planning_cast<const Like>(unicode->with_new_children({pattern, input}));
        check(copy && copy->escape_char() == escape && unicode->clone()->fast_equals(*unicode) &&
              unicode->clone()->hash_code() == unicode->hash_code(), "complete UTF16 escape domain survives copying");
        check(unicode->as_code() != like->as_code() && unicode->to_json() != like->to_json(),
              "code and JSON preserve UTF16 escape metadata");
        if (escape == char16_t(0xd800)) {
            rejects([&] { unicode->sql(); });
            rejects([&] { unicode->simple_string(); });
        }
        else check(unicode->sql().find(" ESCAPE ") != std::string::npos, "BMP escape has SQL spelling");
    }
}

template<class Node> void multi_contracts(bool negated) {
    auto input = planning_node<AttributeReference>("s", d::LogicalType::VARCHAR, false);
    const MultiLikeBase::Patterns patterns{std::string("abc%"), std::nullopt, std::string(""), std::string("abc%")};
    auto expression = planning_node<Node>(input, patterns);
    check(dynamic_cast<const PredicateMarker *>(expression.operator->()) && expression->children().size() == 1 &&
          expression->child() == input && expression->patterns() == patterns &&
          expression->is_not_specified() == negated, "multi unary shape and literal pattern metadata");
    check(expression->data_type() == d::LogicalType::BOOLEAN && expression->nullable() &&
          expression->null_intolerant() && expression->throwable(), "conservative multi facts");
    check(expression->input_types().size() == 1 && expression->check_input_data_types().is_success() &&
          expression->resolved() && expression->references().size() == 1 &&
          expression->references().contains(*input), "patterns are metadata, not expression children/references");
    check(expression->tree_pattern_bits().contains_pattern(TreePattern::LIKE_FAMLIY), "multi source pattern tag");
    auto integer = planning_node<Literal>(d::Value::INTEGER(1));
    check(planning_node<Node>(integer, patterns)->check_input_data_types().is_failure(), "multi requires string child");
    Origin origin; origin.line = 27;
    auto tagged = CurrentOrigin::with_origin(origin, [&] { return planning_node<Node>(input, patterns); });
    const TreeNodeTag<std::string> tag{"multi-like-contract"};
    tagged->set_tag_value(tag, std::string("kept"));
    auto retained = tagged->with_new_patterns({});
    check(retained->origin().line == 27 && retained->get_tag_value(tag) == "kept",
          "pattern replacement preserves origin/tags");
    auto equal = planning_node<Node>(input, patterns);
    check(equal->fast_equals(*expression) && equal->hash_code() == expression->hash_code() &&
          equal->semantic_hash() == expression->semantic_hash(), "independent equal pattern parameters hash identically");
    auto changed_patterns = expression->with_new_patterns({std::nullopt, std::string("new%")});
    check(planning_cast<const Node>(changed_patterns) && changed_patterns->child() == input &&
          changed_patterns->patterns() == MultiLikeBase::Patterns{std::nullopt, std::string("new%")},
          "pattern replacement retains concrete quantifier/negation and child");
    auto copy = planning_cast<const Node>(expression->with_new_children({text("literal")}));
    check(copy && copy->patterns() == patterns && copy->is_not_specified() == negated &&
          copy->references().empty() && copy->foldable(), "child replacement retains ordered NULL/empty/duplicate metadata");
    rejects([&] { expression->with_new_children({}); });
    rejects([&] { expression->with_new_children({input, input}); });
    check(expression->clone()->fast_equals(*expression) && expression->clone()->hash_code() == expression->hash_code() &&
          expression->clone()->semantic_equals(*expression), "multi copy identity/hash");
    for (const auto &different : std::vector<MultiLikeBase::Patterns>{
             {}, {std::string("")}, {std::nullopt},
             {std::nullopt, std::string("abc%"), std::string(""), std::string("abc%")},
             {std::string("abc%"), std::nullopt, std::string("")}}) {
        auto other = planning_node<Node>(input, different);
        check(!expression->fast_equals(*other) && !expression->semantic_equals(*other) &&
              other->patterns() == different && other->nullable(), "empty/NULL/order/multiplicity are distinct planning identities");
    }
    check(expression->sql() == expression->pretty_name() + "(" + input->sql() + ")" &&
          expression->simple_string().find("abc%") != std::string::npos &&
          expression->as_code().find("abc%") != std::string::npos &&
          expression->to_json().find("abc%") != std::string::npos, "source default SQL and metadata-bearing display forms");
}

void plan_consumers_and_rejection() {
    auto input = planning_node<AttributeReference>("text", d::LogicalType::VARCHAR, false);
    auto replacement = planning_node<AttributeReference>("text", d::LogicalType::VARCHAR, false);
    auto relation = planning_node<LocalRelation>(LogicalPlan::Attributes{input});
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({input}));
    const MultiLikeBase::Patterns patterns{std::string("a%"), std::nullopt};
    Expression::Children family{
        planning_node<Like>(input, text("a%")), planning_node<LikeAll>(input, patterns),
        planning_node<NotLikeAll>(input, patterns), planning_node<LikeAny>(input, patterns),
        planning_node<NotLikeAny>(input, patterns)};
    for (const auto &expression : family) {
        auto filter = planning_node<Filter>(expression, relation);
        auto alias = planning_node<Alias>(expression, "matched");
        auto project = planning_node<Project>(Project::ProjectList{alias}, relation);
        check(filter->resolved() && project->resolved() && project->output().at(0)->data_type() == d::LogicalType::BOOLEAN,
              "real Filter/Project consume planning predicates");
        auto rewrite = [&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
            if (node == input) return replacement;
            return {};
        };
        auto changed = planning_cast<const Filter>(filter->transform_expressions_up(rewrite));
        check(changed && changed->condition()->references().contains(*replacement) &&
              !changed->condition()->references().contains(*input), "plan expression traversal updates ExprId references");
        const auto missing_provider = planning_cast<const Like>(expression)
            ? "Like requires a valid native definition provider"
            : "MultiLike requires native binding";
        rejects([&] { compiler.compile(filter->condition()); }, missing_provider);
        rejects([&] { compiler.compile(project->project_list().at(0)); }, missing_provider);
    }
    check(!family[1]->semantic_equals(*family[2]) && !family[3]->semantic_equals(*family[4]) &&
          !family[1]->semantic_equals(*family[3]), "quantifier and per-pattern negation have distinct node identity");
}
}

TEST(LikeFamily, BinaryContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        binary_contracts();
    });
    host.close();
}

TEST(LikeFamily, PlanConsumersAndRejection) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        plan_consumers_and_rejection();
    });
    host.close();
}

TEST(LikeFamily, LikeAll) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        multi_contracts<LikeAll>(false);
    });
    host.close();
}

TEST(LikeFamily, NotLikeAll) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        multi_contracts<NotLikeAll>(true);
    });
    host.close();
}

TEST(LikeFamily, LikeAny) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        multi_contracts<LikeAny>(false);
    });
    host.close();
}

TEST(LikeFamily, NotLikeAny) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        multi_contracts<NotLikeAny>(true);
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
