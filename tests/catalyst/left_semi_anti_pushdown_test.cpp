#include "cspark/catalyst/optimizer/push_down_left_semi_anti_join.hpp"
#include "cspark/catalyst/optimizer/combine_filters.hpp"
#include "cspark/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/optimizer/collapse_project.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/window_functions.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include <iostream>

// Fixed Spark 4.0.1 / 29434ea: PushDownLeftSemiAntiJoin.scala:35-275;
// LeftSemiAntiJoinPushDownSuite:32-493. Functions below carry description only.
namespace {
using namespace cspark::catalyst;
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class T> auto as(const LP &plan) {
    auto node = std::dynamic_pointer_cast<const T>(plan); check(bool(node), "unexpected logical node"); return node;
}
class Function final : public UnevaluableExpression<UnaryExpression>, public WindowFunction {
public:
    explicit Function(Ptr input, bool stable = true) : UnevaluableExpression(std::move(input)), stable_(stable) {}
    bool deterministic() const override { return stable_ && child()->deterministic(); }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "SemiAntiFunctionFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Function>(children.at(0),stable_); }
    bool same_parameters(const Expression &other) const override { return stable_ == static_cast<const Function &>(other).stable_; }
    size_t parameter_hash() const override { return stable_; }
private:
    const bool stable_;
};
struct Fixture {
    AttributePtr a = std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    AttributePtr b = std::make_shared<AttributeReference>("b",duckdb::LogicalType::INTEGER);
    AttributePtr d = std::make_shared<AttributeReference>("d",duckdb::LogicalType::INTEGER);
    AttributePtr e = std::make_shared<AttributeReference>("e",duckdb::LogicalType::INTEGER);
    LP input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
    LP right = std::make_shared<LocalRelation>(LogicalPlan::Attributes{d});
    LP third = std::make_shared<LocalRelation>(LogicalPlan::Attributes{e});
    JoinHint hint{HintInfo{SHUFFLE_MERGE},HintInfo{BROADCAST}};
    auto joined(LP left, bool anti, std::optional<Expr> condition = {}, LP right_input = {}) const {
        JoinType::Ptr type = anti ? JoinType::Ptr(std::make_shared<LeftAnti>()) : JoinType::Ptr(std::make_shared<LeftSemi>());
        return std::make_shared<Join>(std::move(left),right_input ? right_input : right,type,std::move(condition),hint);
    }
    LeftSemiAntiPushDownOptions options() const {
        LeftSemiAntiPushDownOptions result;
        // Pure capability fixture, not proof of production hash/layout qualification.
        result.hash_key_support = [](const Expr &key) { return key->data_type() == duckdb::LogicalType::INTEGER; };
        result.default_literal = [](const Expr &key) {
            if (key->data_type() != duckdb::LogicalType::INTEGER) throw std::logic_error("unqualified fixture key type");
            return std::make_shared<Literal>(duckdb::Value::INTEGER(0));
        };
        return result;
    }
};
Expr equal(Expr a, Expr b) { return std::make_shared<EqualTo>(std::move(a),std::move(b)); }
void same_output(const LP &before, const LP &after) {
    const auto x = before->output(), y = after->output(); check(x.size() == y.size(),"rewrite preserves output width");
    for (size_t i = 0; i < x.size(); ++i) check(x[i]->fast_equals(*y[i]),"rewrite preserves ordered output identity");
}
void project_and_union() {
    Fixture f; PushDownLeftSemiAntiJoin rule;
    auto alias = std::make_shared<Alias>(f.a,"renamed");
    for (bool anti : {false,true}) {
        auto project = std::make_shared<Project>(Project::ProjectList{alias,f.b},f.input);
        auto condition = equal(alias->to_attribute(),f.d);
        auto original = f.joined(project,anti,condition);
        auto result = as<Project>(rule.apply(original)); auto join = as<Join>(result->child());
        check(join->left() == f.input && join->right() == f.right && join->hint() == f.hint &&
            (*join->condition())->fast_equals(*equal(f.a,f.d)),"Project alias expands into pushed semi/anti condition");
        check(result->project_list() == project->project_list(),"original Project expressions retained");
        same_output(original,result);
        auto complex = std::make_shared<Alias>(std::make_shared<IsNotNull>(f.b),"unused_complex");
        auto complex_project = std::make_shared<Project>(Project::ProjectList{f.a,complex},f.input);
        auto blocked = f.joined(complex_project,anti,equal(f.a,f.d));
        check(rule.apply(blocked) == blocked,"even unused complex alias blocks conditioned Project pushdown");
        check(as<Join>(as<Project>(rule.apply(f.joined(complex_project,anti)))->child())->left() == f.input,
            "empty condition bypasses complex-alias guard");
        auto unstable = std::make_shared<Project>(Project::ProjectList{f.a,std::make_shared<Alias>(std::make_shared<Function>(f.b,false),"v")},f.input);
        auto volatile_join = f.joined(unstable,anti,equal(f.a,f.d));
        check(rule.apply(volatile_join) == volatile_join,"nondeterministic Project stays above join");
        auto scalar_plan = std::make_shared<Project>(Project::ProjectList{f.e},f.third);
        auto correlated = std::make_shared<Alias>(std::make_shared<ScalarSubquery>(scalar_plan,Expression::Children{f.a}),"subquery");
        auto with_correlation = f.joined(std::make_shared<Project>(Project::ProjectList{f.a,correlated},f.input),anti,equal(f.a,f.d));
        check(rule.apply(with_correlation) == with_correlation,"correlated scalar projection blocks pushdown");
        auto ordinary = std::make_shared<Alias>(std::make_shared<ScalarSubquery>(scalar_plan),"scalar");
        auto with_scalar = f.joined(std::make_shared<Project>(Project::ProjectList{f.a,ordinary},f.input),anti,equal(f.a,f.d));
        check(as<Join>(as<Project>(rule.apply(with_scalar))->child())->left() == f.input,"ordinary scalar projection remains a leaf alias");
        auto ambiguous = f.joined(project,anti,equal(alias->to_attribute(),f.a),f.input);
        check(rule.apply(ambiguous) == ambiguous,"self-input ExprId overlap referenced by condition blocks Project move");
        auto same_name = std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER);
        auto distinct_right = std::make_shared<LocalRelation>(LogicalPlan::Attributes{same_name});
        check(as<Join>(as<Project>(rule.apply(f.joined(project,anti,equal(alias->to_attribute(),same_name),distinct_right)))->child())->right() == distinct_right,
            "same column name with distinct ExprId does not block move");
        auto a2 = std::make_shared<AttributeReference>("second_a",duckdb::LogicalType::INTEGER);
        auto b2 = std::make_shared<AttributeReference>("second_b",duckdb::LogicalType::INTEGER);
        auto second = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a2,b2});
        auto union_plan = std::make_shared<Union>(f.input,second);
        auto union_join = f.joined(union_plan,anti,equal(f.a,f.d));
        auto rewritten = as<Union>(rule.apply(union_join));
        check(rewritten->children().size() == 2 && as<Join>(rewritten->children()[0])->condition().value()->fast_equals(*equal(f.a,f.d)) &&
            as<Join>(rewritten->children()[1])->condition().value()->fast_equals(*equal(a2,f.d)),
            "Union branches map left condition to each branch output and preserve right references");
        for (const auto &branch : rewritten->children()) check(as<Join>(branch)->right() == f.right && as<Join>(branch)->hint() == f.hint,
            "Union branches preserve same right relation and parent hint");
        same_output(union_join,rewritten);
        auto no_condition = as<Union>(rule.apply(f.joined(union_plan,anti)));
        check(!as<Join>(no_condition->children()[0])->condition() && !as<Join>(no_condition->children()[1])->condition(),
            "Union empty condition copied to every branch");
        auto ambiguous_union = f.joined(union_plan,anti,equal(f.a,a2),second);
        check(rule.apply(ambiguous_union) == ambiguous_union,"Union self-input guard checks every grandchild");
        auto repeated = std::make_shared<Project>(Project::ProjectList{f.a,f.a},f.input);
        auto duplicate_union = std::make_shared<Union>(repeated,second);
        auto mapped = as<Union>(rule.apply(f.joined(duplicate_union,anti,equal(f.a,f.d))));
        check(as<Join>(mapped->children()[1])->condition().value()->fast_equals(*equal(a2,f.d)),
            "duplicate semantic output uses source first-match ordinal rather than final map overwrite");

    }
}
void aggregates(duckdb::Connection &connection) {
    Fixture f; auto options = f.options(); PushDownLeftSemiAntiJoin rule(options);
    auto agg_value = std::make_shared<Alias>(cspark::bind_native_sum(connection,f.b)->to_aggregate_expression(),"aggregate_output");
    auto aggregate = std::make_shared<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a,agg_value},f.input);
    auto key = equal(f.a,f.d); auto residual = std::make_shared<IsNotNull>(agg_value->to_attribute());
    for (bool anti : {false,true}) {
        auto original = f.joined(aggregate,anti,key);
        auto result = as<Aggregate>(rule.apply(original));
        check(as<Join>(result->child())->left() == f.input && result->aggregate_expressions() == aggregate->aggregate_expressions(),
            "eligible broadcast gate pushes semi/anti below nonempty grouped Aggregate");
        same_output(original,result);
        auto partial = f.joined(aggregate,anti,std::make_shared<And>(key,residual));
        if (anti) check(rule.apply(partial) == partial,"anti requires all aggregate predicates to move");
        else {
            auto filter = as<Filter>(rule.apply(partial));
            check(filter->condition() == residual && (*as<Join>(as<Aggregate>(filter->child())->child())->condition())->fast_equals(*key),
                "semi leaves aggregate-only residual above original aggregate");
        }
        auto lost_right = f.joined(aggregate,anti,std::make_shared<And>(key,equal(agg_value->to_attribute(),f.d)));
        check(rule.apply(lost_right) == lost_right,"residual referring right side cannot become Filter above semi/anti");
        auto global = std::make_shared<Aggregate>(Expression::Children{},Aggregate::AggregateList{agg_value},f.input);
        auto global_join = f.joined(global,anti,equal(agg_value->to_attribute(),f.d));
        check(rule.apply(global_join) == global_join,"global aggregate cannot be pushed through");
    }
    auto disabled = options; disabled.join_selection.auto_broadcast_join_threshold = -1;
    auto no_hint = std::make_shared<Join>(aggregate,f.right,std::make_shared<LeftSemi>(),key);
    check(PushDownLeftSemiAntiJoin(disabled).apply(no_hint) == no_hint,"disabled automatic broadcast blocks unhinted aggregate pushdown");
    auto hinted = f.joined(aggregate,false,key);
    check(bool(std::dynamic_pointer_cast<const Aggregate>(PushDownLeftSemiAntiJoin(disabled).apply(hinted))),"explicit right broadcast hint preserves original helper precedence");
    auto shuffled = std::make_shared<Join>(aggregate,f.right,std::make_shared<LeftSemi>(),key,JoinHint{{},HintInfo{SHUFFLE_HASH}});
    check(rule.apply(shuffled) == shuffled,"hinted shuffled hash is not replaced by size-based broadcast");
    auto null_safe = std::make_shared<EqualNullSafe>(f.a,f.d);
    auto nullsafe_join = std::make_shared<Join>(aggregate,f.right,std::make_shared<LeftAnti>(),null_safe);
    check(bool(std::dynamic_pointer_cast<const Aggregate>(rule.apply(nullsafe_join))),"null-safe keys consume configured default literal factory");
}
void window_and_unary() {
    Fixture f; PushDownLeftSemiAntiJoin rule;
    auto spec = std::make_shared<WindowSpecDefinition>(Expression::Children{f.a},SortOrder::Ordering{},std::make_shared<UnspecifiedFrame>());
    auto output = std::make_shared<Alias>(std::make_shared<WindowExpression>(std::make_shared<Function>(f.b),spec),"window");
    auto window = std::make_shared<Window>(Window::WindowExpressions{output},Expression::Children{f.a},SortOrder::Ordering{},f.input);
    auto key = equal(f.a,f.d); auto residual = std::make_shared<IsNotNull>(f.b);
    for (bool anti : {false,true}) {
        auto original = f.joined(window,anti,key);
        auto result = as<Window>(rule.apply(original));
        check(as<Join>(result->child())->left() == f.input && result->window_expressions() == window->window_expressions(),"partition-only semi/anti condition moves under Window");
        same_output(original,result);
        auto partial = f.joined(window,anti,std::make_shared<And>(key,residual));
        if (anti) check(rule.apply(partial) == partial,"anti cannot leave Window residual");
        else check(as<Filter>(rule.apply(partial))->condition() == residual,"semi leaves nonpartition residual above Window");
        auto bad_partition = std::make_shared<Window>(Window::WindowExpressions{output},Expression::Children{std::make_shared<Literal>(duckdb::Value::INTEGER(1))},SortOrder::Ordering{},f.input);
        auto unsupported = f.joined(bad_partition,anti,key);
        check(rule.apply(unsupported) == unsupported,"computed partition expression blocks Window pushdown");
        auto sort = std::make_shared<Sort>(SortOrder::Ordering{std::make_shared<SortOrder>(f.a,SortDirection::ascending())},true,f.input);
        auto sorted = f.joined(sort,anti,key);
        check(as<Join>(as<Sort>(rule.apply(sorted))->child())->left() == f.input,"permitted Sort unary pushes semi/anti");
        auto repartition = std::make_shared<Repartition>(3,true,f.input);
        check(!as<Join>(as<Repartition>(rule.apply(f.joined(repartition,anti)))->child())->condition(),"allowed unary handles empty condition");
        auto limit = std::make_shared<LocalLimit>(std::make_shared<Literal>(duckdb::Value::INTEGER(3)),f.input);
        auto limited = f.joined(limit,anti,key);
        check(rule.apply(limited) == limited,"Limit absent from source whitelist retains join above it");
        auto z = std::make_shared<AttributeReference>("expanded",duckdb::LogicalType::INTEGER);
        auto expand = std::make_shared<Expand>(Expand::Projections{{f.a,f.b}},LogicalPlan::Attributes{f.a,z},f.input);
        auto expanded = f.joined(expand,anti,std::make_shared<And>(key,std::make_shared<IsNotNull>(z)));
        if (anti) check(rule.apply(expanded) == expanded,"anti generic unary partial remains unchanged");
        else check(bool(std::dynamic_pointer_cast<const Expand>(as<Filter>(rule.apply(expanded))->child())),"semi Expand output residual remains above operator");
    }
}
void join_directions() {
    Fixture f; PushLeftSemiLeftAntiThroughJoin rule;
    auto parent_hint = f.hint; JoinHint child_hint{HintInfo{SHUFFLE_HASH},HintInfo{SHUFFLE_MERGE}};
    for (bool anti : {false,true}) for (int kind = 0; kind < 5; ++kind) for (bool child_has_condition : {false,true}) {
        JoinType::Ptr type;
        if (kind == 0) type = std::make_shared<Inner>();
        if (kind == 1) type = std::make_shared<Cross>();
        if (kind == 2) type = std::make_shared<LeftOuter>();
        if (kind == 3) type = std::make_shared<RightOuter>();
        if (kind == 4) type = std::make_shared<FullOuter>();
        std::optional<Expr> child_condition = child_has_condition ? std::optional<Expr>(equal(f.a,f.e)) : std::nullopt;
        auto child = std::make_shared<Join>(f.input,f.third,type,child_condition,child_hint);
        for (int direction = 0; direction < 4; ++direction) {
            std::optional<Expr> condition;
            if (direction == 1) condition = equal(f.a,f.d);
            if (direction == 2) condition = equal(f.e,f.d);
            if (direction == 3) condition = std::make_shared<And>(equal(f.a,f.d),equal(f.e,f.d));
            auto original = f.joined(child,anti,condition);
            const bool to_right = direction == 2 || (direction == 0 && kind == 3);
            const bool allowed = kind != 4 && direction != 3 && !(to_right && kind == 2) && !(!to_right && kind == 3);
            auto actual = rule.apply(original);
            if (!allowed) { check(actual == original,"illegal join direction retains original plan"); continue; }
            auto outer = as<Join>(actual); auto pushed = as<Join>(to_right ? outer->right() : outer->left());
            check(outer->join_type() == type && outer->condition() == child_condition && outer->hint() == child_hint &&
                pushed->join_type() == original->join_type() && pushed->condition() == condition && pushed->hint() == parent_hint && pushed->right() == f.right,
                "direction preserves parent/child join condition, type, hints and right input");
            same_output(original,actual);
        }
    }
}
class Batch final : public RuleExecutor<LogicalPlan> {
protected:
    std::string name() const override { return "SemiAntiSourceBatchFixture"; }
    std::vector<RuleExecutor<LogicalPlan>::Batch> batches() const override {
        return {{"Filter Pushdown",fixed_point(10),{std::make_shared<CombineFilters>(),std::make_shared<PushPredicateThroughNonJoin>(),
            std::make_shared<PushDownLeftSemiAntiJoin>(),std::make_shared<PushLeftSemiLeftAntiThroughJoin>(),
            std::make_shared<BooleanSimplification>(),std::make_shared<CollapseProject>()}}};
    }
};
void combined_batch() {
    Fixture f; Batch executor;
    auto first = std::make_shared<Project>(Project::ProjectList{f.a,f.b},f.input);
    auto second = std::make_shared<Project>(Project::ProjectList{f.a},first);
    auto sort = std::make_shared<Sort>(SortOrder::Ordering{std::make_shared<SortOrder>(f.a,SortDirection::ascending())},true,second);
    auto original = f.joined(sort,false,equal(f.a,f.d));
    auto actual = as<Sort>(executor.execute(original));
    auto project = as<Project>(actual->child()); auto join = as<Join>(project->child());
    check(join->left() == f.input && join->right() == f.right && project->project_list().size() == 1,
        "source six-rule FixedPoint combines unary/project pushdown and CollapseProject");
    check(executor.execute(actual)->fast_equals(*actual),"combined source batch reaches stable plan");
    same_output(original,actual);
}
}
int main() {
    try { duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
        project_and_union(); aggregates(connection); window_and_unary(); join_directions(); combined_batch();
        std::cout << "Left semi/anti pushdown contracts passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
