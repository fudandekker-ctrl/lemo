#include "cspark/catalyst/optimizer/eliminate_outer_join.hpp"
#include "cspark/catalyst/optimizer/push_predicate_through_join.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include <iostream>

// Fixed Spark 4.0.1 / 29434ea: joins.scala:158-238,
// OuterJoinEliminationSuite and AggregateOptimizeSuite:110-219.
namespace {
using namespace cspark::catalyst;
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *message) {
    bool caught = false; try { action(); } catch (const std::logic_error &) { caught = true; }
    check(caught, message);
}
template<class T> auto as(LP plan) {
    auto node = std::dynamic_pointer_cast<const T>(plan); check(bool(node), "unexpected logical node"); return node;
}
class Volatile final : public UnaryExpression {
public:
    explicit Volatile(Ptr input) : UnaryExpression(std::move(input)) {}
    bool deterministic() const override { return false; }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    std::string node_name() const override { return "VolatileOuterJoinFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Volatile>(children.at(0)); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
struct Fixture {
    AttributePtr a = std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER,true);
    AttributePtr b = std::make_shared<AttributeReference>("b",duckdb::LogicalType::INTEGER,true);
    LP left = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    LP right = std::make_shared<LocalRelation>(LogicalPlan::Attributes{b});
    cspark::CatalystExpressionCompiler compiler;
    EliminateOuterJoinOptions options;
    explicit Fixture(duckdb::Connection &connection) : compiler(connection,AttributeSeq({a,b})) {
        options.evaluate = [&](const Expr &expression) { return compiler.evaluate_for_folding(expression); };
        options.constraints.constraint_propagation_enabled = false;
    }
    auto joined(JoinType::Ptr type, LP l = {}, LP r = {}, std::optional<Expr> condition = {}) {
        return std::make_shared<Join>(l ? l : left,r ? r : right,std::move(type),std::move(condition),
            JoinHint{HintInfo{BROADCAST},HintInfo{SHUFFLE_HASH}});
    }
    auto filtered(JoinType::Ptr type, Expr predicate) { return std::make_shared<Filter>(std::move(predicate),joined(std::move(type))); }
};
class Batch final : public RuleExecutor<LogicalPlan> {
public:
    explicit Batch(EliminateOuterJoinOptions options) : options_(std::move(options)) {}
protected:
    std::string name() const override { return "OuterJoinSourceBatchFixture"; }
    std::vector<RuleExecutor<LogicalPlan>::Batch> batches() const override {
        return {{"outer join", once, {std::make_shared<EliminateOuterJoin>(options_),std::make_shared<PushPredicateThroughJoin>()}}};
    }
private:
    EliminateOuterJoinOptions options_;
};
void filter_contracts(duckdb::Connection &connection) {
    Fixture f(connection); EliminateOuterJoin rule(f.options);
    auto left_pred = std::make_shared<IsNotNull>(f.a), right_pred = std::make_shared<IsNotNull>(f.b);
    struct Case { JoinType::Ptr type; Expr predicate; std::string expected; };
    for (const auto &item : std::vector<Case>{
            {std::make_shared<FullOuter>(),std::make_shared<And>(left_pred,right_pred),"INNER"},
            {std::make_shared<FullOuter>(),left_pred,"LEFT OUTER"},
            {std::make_shared<FullOuter>(),right_pred,"RIGHT OUTER"},
            {std::make_shared<RightOuter>(),left_pred,"INNER"},
            {std::make_shared<LeftOuter>(),right_pred,"INNER"}}) {
        auto original = f.filtered(item.type,item.predicate); auto result = as<Filter>(rule.apply(original));
        auto join = as<Join>(result->child()), old_join = as<Join>(original->child());
        check(join->join_type()->sql() == item.expected, "source join-type reduction");
        check(result->condition() == item.predicate && join->left() == f.left && join->right() == f.right &&
            join->hint() == old_join->hint(), "condition/input/hint identity preserved");
        check(result->output()[0]->expr_id() == f.a->expr_id() && result->output()[1]->expr_id() == f.b->expr_id(),
            "nullability change preserves column identities");
        check(rule.apply(result)->fast_equals(*result), "repeat application stable");
    }
    for (const auto &predicate : Expression::Children{
            std::make_shared<IsNull>(f.b),std::make_shared<Or>(left_pred,right_pred),
            std::make_shared<IsNotNull>(std::make_shared<Coalesce>(Expression::Children{f.a,f.b})),
            std::make_shared<Volatile>(right_pred), std::make_shared<Exists>(f.right),
            std::make_shared<Exists>(f.right,Expression::Children{f.a})}) {
        auto input = f.filtered(std::make_shared<FullOuter>(),predicate);
        check(rule.apply(input) == input, "non-rejecting/mixed/nondeterministic/subquery predicates retain outer join");
    }
    Batch batch(f.options); auto input = f.filtered(std::make_shared<FullOuter>(),std::make_shared<And>(left_pred,right_pred));
    auto result = as<Join>(batch.execute(input));
    check(dynamic_cast<const Inner *>(result->join_type().get()) && as<Filter>(result->left())->condition() == left_pred &&
        as<Filter>(result->right())->condition() == right_pred,"source Once batch reduces then pushes predicates to real children");
    // Native execution errors are recoverable; binding/config/internal errors are not.
    auto invalid = f.compiler.bind_cast(std::make_shared<Cast>(std::make_shared<Literal>(duckdb::Value("invalid integer")),duckdb::LogicalType::INTEGER));
    auto throwing = std::make_shared<IsNull>(std::make_shared<If>(right_pred,
        std::make_shared<Literal>(duckdb::Value::INTEGER(1)),invalid));
    auto error_input = f.filtered(std::make_shared<LeftOuter>(),throwing);
    check(rule.apply(error_input) == error_input, "recoverable native null-input error retains original join");
    auto unavailable = f.options; unavailable.evaluate = [](const Expr &) { return ConstantEvaluation::not_foldable(); };
    auto candidate = f.filtered(std::make_shared<LeftOuter>(),right_pred);
    check(EliminateOuterJoin(unavailable).apply(candidate) == candidate, "native nonconstant probe proves nothing");
    // RuleId ineffective markers belong to a query/configuration; do not reuse
    // an old plan when changing the service in this error-boundary fixture.
    unavailable.evaluate = [](const Expr &) -> ConstantEvaluation { throw std::logic_error("missing native binding"); };
    rejects([&]{ EliminateOuterJoin(unavailable).apply(f.filtered(std::make_shared<LeftOuter>(),right_pred)); },"binding/config error must propagate");
    unavailable.evaluate = [](const Expr &) { return ConstantEvaluation::evaluated(duckdb::Value::INTEGER(0)); };
    rejects([&]{ EliminateOuterJoin(unavailable).apply(f.filtered(std::make_shared<LeftOuter>(),right_pred)); },"nonboolean evaluator result is contract error");
    auto nonnullable = std::make_shared<AttributeReference>("n",duckdb::LogicalType::INTEGER,false);
    auto guarded = std::make_shared<Filter>(std::make_shared<IsNotNull>(nonnullable),f.joined(std::make_shared<LeftOuter>(),{},
        std::make_shared<LocalRelation>(LogicalPlan::Attributes{nonnullable})));
    rejects([&]{ rule.apply(guarded); },"unqualified nonnullable source getter path explicitly rejected");
}
void lazy_and_constraints(duckdb::Connection &connection) {
    Fixture f(connection); auto options = f.options; size_t calls = 0;
    options.evaluate = [&](const Expr &expression) { ++calls; return f.compiler.evaluate_for_folding(expression); };
    auto a = std::make_shared<IsNotNull>(f.a), b = std::make_shared<IsNotNull>(f.b);
    auto mixed = std::make_shared<And>(a,b);
    EliminateOuterJoin rule(options);
    rule.apply(f.filtered(std::make_shared<LeftOuter>(),mixed)); check(calls == 1,"LeftOuter evaluates only right-side exists");
    calls = 0; rule.apply(f.filtered(std::make_shared<RightOuter>(),mixed)); check(calls == 1,"RightOuter evaluates only left-side exists");
    calls = 0; rule.apply(f.filtered(std::make_shared<FullOuter>(),mixed)); check(calls == 2,"FullOuter probes each lazy side once");
    auto equality = f.compiler.bind_comparison(std::make_shared<EqualTo>(f.a,f.b));
    auto cross = f.filtered(std::make_shared<FullOuter>(),equality);
    check(rule.apply(cross) == cross,"disabled inference retains mixed-side predicate");
    auto inferred_options = f.options; inferred_options.constraints.constraint_propagation_enabled = true;
    auto fresh_cross = f.filtered(std::make_shared<FullOuter>(),equality);
    auto inferred = as<Join>(as<Filter>(EliminateOuterJoin(inferred_options).apply(fresh_cross))->child());
    check(dynamic_cast<const Inner *>(inferred->join_type().get()),"real filter constraints supply both nonnull side predicates");
}
void aggregate_and_keys(duckdb::Connection &connection) {
    Fixture f(connection); EliminateOuterJoin rule(f.options);
    for (bool left : {true,false}) {
        const auto input = left ? f.left : f.right; const auto attr = left ? f.a : f.b;
        auto join = f.joined(left ? JoinType::Ptr(std::make_shared<LeftOuter>()) : JoinType::Ptr(std::make_shared<RightOuter>()));
        auto maximum = cspark::bind_native_max(connection,attr)->to_aggregate_expression();
        auto sum_function = cspark::bind_native_sum(connection,attr);
        auto distinct_sum = sum_function->to_aggregate_expression(true);
        auto sum = sum_function->to_aggregate_expression();
        for (const auto &call : {maximum,distinct_sum}) {
            auto alias = std::make_shared<Alias>(call,"aggregate_result");
            auto aggregate = std::make_shared<Aggregate>(Expression::Children{},Aggregate::AggregateList{alias},join);
            auto result = as<Aggregate>(rule.apply(aggregate));
            check(result->child() == input && result->aggregate_expressions() == aggregate->aggregate_expressions(),
                "duplicate-agnostic or DISTINCT aggregate retains result identity and removes unused side");
        }
        auto sensitive = std::make_shared<Aggregate>(Expression::Children{},Aggregate::AggregateList{std::make_shared<Alias>(sum,"s")},join);
        check(rule.apply(sensitive) == sensitive,"SUM multiplicity prevents removal");
        auto grouping = std::make_shared<Aggregate>(Expression::Children{attr},Aggregate::AggregateList{attr},join);
        check(as<Aggregate>(rule.apply(grouping))->child() == input,"group-only removes duplicate-producing unused side");
        auto projected = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(attr,"renamed")},join);
        auto output = projected->output()[0];
        auto over_project = std::make_shared<Aggregate>(Expression::Children{output},Aggregate::AggregateList{output},projected);
        auto result = as<Aggregate>(rule.apply(over_project));
        check(as<Project>(result->child())->child() == input && result->aggregate_expressions() == over_project->aggregate_expressions(),
            "aggregate across deterministic alias Project preserves both layers");
        auto volatile_project = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::make_shared<Volatile>(attr),"v")},join);
        auto v = volatile_project->output()[0];
        auto unstable = std::make_shared<Aggregate>(Expression::Children{v},Aggregate::AggregateList{v},volatile_project);
        check(rule.apply(unstable) == unstable,"non-deterministic intervening Project retains join");
    }
    auto unique = std::make_shared<Aggregate>(Expression::Children{f.b},Aggregate::AggregateList{f.b},f.right);
    auto equality = std::make_shared<EqualTo>(f.a,f.b);
    auto join = f.joined(std::make_shared<LeftOuter>(),{},unique,equality);
    auto project = std::make_shared<Project>(Project::ProjectList{f.a},join);
    check(as<Project>(rule.apply(project))->child() == f.left,"real distinct-key producer proves removable right side");
    auto both = std::make_shared<Project>(Project::ProjectList{f.a,f.b},join);
    check(rule.apply(both) == both,"referencing nullable side prevents unique-key elimination");
    auto not_unique = std::make_shared<Project>(Project::ProjectList{f.a},f.joined(std::make_shared<LeftOuter>(),{},{},equality));
    check(rule.apply(not_unique) == not_unique,"missing unique key prevents removal");
    auto right_unique = std::make_shared<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a},f.left);
    auto mirrored = std::make_shared<Project>(Project::ProjectList{f.b},f.joined(std::make_shared<RightOuter>(),right_unique,{},equality));
    check(as<Project>(rule.apply(mirrored))->child() == f.right,"unique left key removes RightOuter side");
    auto non_equi = std::make_shared<Project>(Project::ProjectList{f.a},f.joined(std::make_shared<LeftOuter>(),{},unique,
        std::make_shared<GreaterThan>(f.a,f.b)));
    check(rule.apply(non_equi) == non_equi,"non-equi condition cannot prove at-most-one matching row");
    auto extra = std::make_shared<AttributeReference>("extra",duckdb::LogicalType::INTEGER,true);
    auto two_columns = std::make_shared<LocalRelation>(LogicalPlan::Attributes{f.b,extra});
    auto composite = std::make_shared<Aggregate>(Expression::Children{f.b,extra},Aggregate::AggregateList{f.b,extra},two_columns);
    auto partial_key = std::make_shared<Project>(Project::ProjectList{f.a},f.joined(std::make_shared<LeftOuter>(),{},composite,equality));
    check(rule.apply(partial_key) == partial_key,"join keys must contain an entire distinct key");
    auto residual = std::make_shared<And>(equality,std::make_shared<IsNotNull>(f.b));
    auto with_residual = std::make_shared<Project>(Project::ProjectList{f.a},f.joined(std::make_shared<LeftOuter>(),{},unique,residual));
    check(as<Project>(rule.apply(with_residual))->child() == f.left,"extra residual condition does not invalidate uniqueness bound");
    auto disabled = f.options; disabled.distinct_keys.propagate_distinct_keys_enabled = false;
    auto fresh_unique = std::make_shared<Aggregate>(Expression::Children{f.b},Aggregate::AggregateList{f.b},f.right);
    auto no_propagation = std::make_shared<Project>(Project::ProjectList{f.a},f.joined(std::make_shared<LeftOuter>(),{},fresh_unique,equality));
    check(EliminateOuterJoin(disabled).apply(no_propagation) == no_propagation,"distinct-key switch disables unique-side proof");
    auto both_sides = std::make_shared<Aggregate>(Expression::Children{f.a,f.b},Aggregate::AggregateList{f.a,f.b},
        f.joined(std::make_shared<LeftOuter>()));
    check(rule.apply(both_sides) == both_sides,"aggregate references on discarded side prevent removal");

}
}
int main() {
    try { duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
        filter_contracts(connection); lazy_and_constraints(connection); aggregate_and_keys(connection);
        std::cout << "Outer join elimination contracts passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
