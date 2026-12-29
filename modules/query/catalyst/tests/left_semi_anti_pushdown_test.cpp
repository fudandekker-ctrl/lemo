#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/push_down_left_semi_anti_join.hpp"
#include "lemo/catalyst/optimizer/combine_filters.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/optimizer/collapse_project.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/window_functions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>

// Fixed Spark 4.0.1 / 29434ea: PushDownLeftSemiAntiJoin.scala:35-275;
// LeftSemiAntiJoinPushDownSuite:32-493. Functions below carry description only.
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F fn) {auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class T> auto as(const LP &plan) {
    auto node = cast<const T>(plan); check(bool(node), "unexpected logical node"); return node;
}
class Function final : public UnevaluableExpression<UnaryExpression>, public WindowFunction {
private:
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<bool> fields;};friend struct NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr input,bool stable=true) {return {capture_origin(),prepare_children(access,Children{input}),{stable}};}
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args) noexcept : UnevaluableExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {UnevaluableExpression::Trace(v);WindowFunction::Trace(v);fields_.Trace(v);}
    bool deterministic() const override { return fields_.get<0>() && child()->deterministic(); }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "SemiAntiFunctionFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return make<Function>(children.at(0),fields_.get<0>()); }
    bool same_parameters(const Expression &other) const override { return fields_.get<0>() == static_cast<const Function &>(other).fields_.get<0>(); }
    size_t parameter_hash() const override { return fields_.get<0>(); }
private:
    PlanningFields<bool> fields_;
};
struct Fixture {
    AttributePtr a = make<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    AttributePtr b = make<AttributeReference>("b",duckdb::LogicalType::INTEGER);
    AttributePtr d = make<AttributeReference>("d",duckdb::LogicalType::INTEGER);
    AttributePtr e = make<AttributeReference>("e",duckdb::LogicalType::INTEGER);
    LP input = make<LocalRelation>(LogicalPlan::Attributes{a,b});
    LP right = make<LocalRelation>(LogicalPlan::Attributes{d});
    LP third = make<LocalRelation>(LogicalPlan::Attributes{e});
    JoinHint hint{HintInfo{SHUFFLE_MERGE},HintInfo{BROADCAST}};
    auto joined(LP left, bool anti, std::optional<Expr> condition = {}, LP right_input = {}) const {
        JoinType::Ptr type = anti ? JoinType::Ptr(make<LeftAnti>()) : JoinType::Ptr(make<LeftSemi>());
        return make<Join>(std::move(left),right_input ? right_input : right,type,std::move(condition),hint);
    }
    LeftSemiAntiPushDownOptions options() const {
        LeftSemiAntiPushDownOptions result;
        // Pure capability fixture, not proof of production hash/layout qualification.
        result.hash_key_support=closure<JoinSelectionHelper::HashKeySupport>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &key){return key->data_type()==duckdb::LogicalType::INTEGER;});
        result.default_literal=closure<ExtractEquiJoinKeys::DefaultLiteralFactory>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &key)->PlanningBorrow<const Literal> {
            if (key->data_type() != duckdb::LogicalType::INTEGER) throw std::logic_error("unqualified fixture key type");
            return make<Literal>(duckdb::Value::INTEGER(0));
        });
        return result;
    }
};
Expr equal(Expr a, Expr b) { return make<EqualTo>(std::move(a),std::move(b)); }
void same_output(const LP &before, const LP &after) {
    const auto x = before->output(), y = after->output(); check(x.size() == y.size(),"rewrite preserves output width");
    for (size_t i = 0; i < x.size(); ++i) check(x[i]->fast_equals(*y[i]),"rewrite preserves ordered output identity");
}
void project_and_union() {
    Fixture f; auto rule=make<PushDownLeftSemiAntiJoin>();
    auto alias = make<Alias>(f.a,"renamed");
    for (bool anti : {false,true}) {
        auto project = make<Project>(Project::ProjectList{alias,f.b},f.input);
        auto condition = equal(alias->to_attribute(),f.d);
        auto original = f.joined(project,anti,condition);
        auto result = as<Project>(rule->apply(original)); auto join = as<Join>(result->child());
        check(join->left() == f.input && join->right() == f.right && join->hint() == f.hint &&
            (*join->condition())->fast_equals(*equal(f.a,f.d)),"Project alias expands into pushed semi/anti condition");
        check(result->project_list().to_vector() == project->project_list().to_vector(),"original Project expressions retained");
        same_output(original,result);
        auto complex = make<Alias>(make<IsNotNull>(f.b),"unused_complex");
        auto complex_project = make<Project>(Project::ProjectList{f.a,complex},f.input);
        auto blocked = f.joined(complex_project,anti,equal(f.a,f.d));
        check(rule->apply(blocked) == blocked,"even unused complex alias blocks conditioned Project pushdown");
        check(as<Join>(as<Project>(rule->apply(f.joined(complex_project,anti)))->child())->left() == f.input,
            "empty condition bypasses complex-alias guard");
        auto unstable = make<Project>(Project::ProjectList{f.a,make<Alias>(make<Function>(f.b,false),"v")},f.input);
        auto volatile_join = f.joined(unstable,anti,equal(f.a,f.d));
        check(rule->apply(volatile_join) == volatile_join,"nondeterministic Project stays above join");
        auto scalar_plan = make<Project>(Project::ProjectList{f.e},f.third);
        auto correlated = make<Alias>(make<ScalarSubquery>(scalar_plan,Expression::Children{f.a}),"subquery");
        auto with_correlation = f.joined(make<Project>(Project::ProjectList{f.a,correlated},f.input),anti,equal(f.a,f.d));
        check(rule->apply(with_correlation) == with_correlation,"correlated scalar projection blocks pushdown");
        auto ordinary = make<Alias>(make<ScalarSubquery>(scalar_plan),"scalar");
        auto with_scalar = f.joined(make<Project>(Project::ProjectList{f.a,ordinary},f.input),anti,equal(f.a,f.d));
        check(as<Join>(as<Project>(rule->apply(with_scalar))->child())->left() == f.input,"ordinary scalar projection remains a leaf alias");
        auto ambiguous = f.joined(project,anti,equal(alias->to_attribute(),f.a),f.input);
        check(rule->apply(ambiguous) == ambiguous,"self-input ExprId overlap referenced by condition blocks Project move");
        auto same_name = make<AttributeReference>("a",duckdb::LogicalType::INTEGER);
        auto distinct_right = make<LocalRelation>(LogicalPlan::Attributes{same_name});
        check(as<Join>(as<Project>(rule->apply(f.joined(project,anti,equal(alias->to_attribute(),same_name),distinct_right)))->child())->right() == distinct_right,
            "same column name with distinct ExprId does not block move");
        auto a2 = make<AttributeReference>("second_a",duckdb::LogicalType::INTEGER);
        auto b2 = make<AttributeReference>("second_b",duckdb::LogicalType::INTEGER);
        auto second = make<LocalRelation>(LogicalPlan::Attributes{a2,b2});
        auto union_plan = make<Union>(f.input,second);
        auto union_join = f.joined(union_plan,anti,equal(f.a,f.d));
        auto rewritten = as<Union>(rule->apply(union_join));
        check(rewritten->children().size() == 2 && as<Join>(rewritten->children()[0])->condition().value()->fast_equals(*equal(f.a,f.d)) &&
            as<Join>(rewritten->children()[1])->condition().value()->fast_equals(*equal(a2,f.d)),
            "Union branches map left condition to each branch output and preserve right references");
        for (const auto &branch : rewritten->children()) check(as<Join>(branch)->right() == f.right && as<Join>(branch)->hint() == f.hint,
            "Union branches preserve same right relation and parent hint");
        same_output(union_join,rewritten);
        auto no_condition = as<Union>(rule->apply(f.joined(union_plan,anti)));
        check(!as<Join>(no_condition->children()[0])->condition() && !as<Join>(no_condition->children()[1])->condition(),
            "Union empty condition copied to every branch");
        auto ambiguous_union = f.joined(union_plan,anti,equal(f.a,a2),second);
        check(rule->apply(ambiguous_union) == ambiguous_union,"Union self-input guard checks every grandchild");
        const auto list = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
        const auto strict = make<AttributeReference>("items", list)->with_type_annotations(TypeAnnotations::collection(list, false));
        const auto loose = make<AttributeReference>("more", list)->with_type_annotations(TypeAnnotations::collection(list, true));
        const auto mixed = make<Union>(make<LocalRelation>(LogicalPlan::Attributes{strict}),
            make<LocalRelation>(LogicalPlan::Attributes{loose}));
        const auto guarded = f.joined(mixed, anti, make<IsNotNull>(mixed->output()[0]));
        check(rule->apply(guarded) == guarded, "semi/anti predicate requires merged element nullability");
        auto repeated = make<Project>(Project::ProjectList{f.a,f.a},f.input);
        auto duplicate_union = make<Union>(repeated,second);
        auto mapped = as<Union>(rule->apply(f.joined(duplicate_union,anti,equal(f.a,f.d))));
        check(as<Join>(mapped->children()[1])->condition().value()->fast_equals(*equal(a2,f.d)),
            "duplicate semantic output uses source first-match ordinal rather than final map overwrite");

    }
}
void aggregates(duckdb::Connection &connection) {
    Fixture f; auto options = f.options(); auto rule=make<PushDownLeftSemiAntiJoin>(options);
    auto agg_value = make<Alias>(lemo::bind_native_sum(connection,f.b)->to_aggregate_expression(),"aggregate_output");
    auto aggregate = make<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a,agg_value},f.input);
    auto key = equal(f.a,f.d); auto residual = make<IsNotNull>(agg_value->to_attribute());
    for (bool anti : {false,true}) {
        auto original = f.joined(aggregate,anti,key);
        auto result = as<Aggregate>(rule->apply(original));
        check(as<Join>(result->child())->left() == f.input && result->aggregate_expressions() == aggregate->aggregate_expressions(),
            "eligible broadcast gate pushes semi/anti below nonempty grouped Aggregate");
        same_output(original,result);
        auto partial = f.joined(aggregate,anti,make<And>(key,residual));
        if (anti) check(rule->apply(partial) == partial,"anti requires all aggregate predicates to move");
        else {
            auto filter = as<Filter>(rule->apply(partial));
            check(filter->condition() == residual && (*as<Join>(as<Aggregate>(filter->child())->child())->condition())->fast_equals(*key),
                "semi leaves aggregate-only residual above original aggregate");
        }
        auto lost_right = f.joined(aggregate,anti,make<And>(key,equal(agg_value->to_attribute(),f.d)));
        check(rule->apply(lost_right) == lost_right,"residual referring right side cannot become Filter above semi/anti");
        auto global = make<Aggregate>(Expression::Children{},Aggregate::AggregateList{agg_value},f.input);
        auto global_join = f.joined(global,anti,equal(agg_value->to_attribute(),f.d));
        check(rule->apply(global_join) == global_join,"global aggregate cannot be pushed through");
    }
    auto disabled = options; disabled.join_selection.auto_broadcast_join_threshold = -1;
    auto no_hint = make<Join>(aggregate,f.right,make<LeftSemi>(),key);
    check(make<PushDownLeftSemiAntiJoin>(disabled)->apply(no_hint) == no_hint,"disabled automatic broadcast blocks unhinted aggregate pushdown");
    auto hinted = f.joined(aggregate,false,key);
    check(bool(cast<const Aggregate>(make<PushDownLeftSemiAntiJoin>(disabled)->apply(hinted))),"explicit right broadcast hint preserves original helper precedence");
    auto shuffled = make<Join>(aggregate,f.right,make<LeftSemi>(),key,JoinHint{{},HintInfo{SHUFFLE_HASH}});
    check(rule->apply(shuffled) == shuffled,"hinted shuffled hash is not replaced by size-based broadcast");
    auto null_safe = make<EqualNullSafe>(f.a,f.d);
    auto nullsafe_join = make<Join>(aggregate,f.right,make<LeftAnti>(),null_safe);
    check(bool(cast<const Aggregate>(rule->apply(nullsafe_join))),"null-safe keys consume configured default literal factory");
}
void window_and_unary() {
    Fixture f; auto rule=make<PushDownLeftSemiAntiJoin>();
    auto spec = make<WindowSpecDefinition>(Expression::Children{f.a},SortOrder::Ordering{},make<UnspecifiedFrame>());
    auto output = make<Alias>(make<WindowExpression>(make<Function>(f.b),spec),"window");
    auto window = make<Window>(Window::WindowExpressions{output},Expression::Children{f.a},SortOrder::Ordering{},f.input);
    auto key = equal(f.a,f.d); auto residual = make<IsNotNull>(f.b);
    for (bool anti : {false,true}) {
        auto original = f.joined(window,anti,key);
        auto result = as<Window>(rule->apply(original));
        check(as<Join>(result->child())->left() == f.input && result->window_expressions() == window->window_expressions(),"partition-only semi/anti condition moves under Window");
        same_output(original,result);
        auto partial = f.joined(window,anti,make<And>(key,residual));
        if (anti) check(rule->apply(partial) == partial,"anti cannot leave Window residual");
        else check(as<Filter>(rule->apply(partial))->condition() == residual,"semi leaves nonpartition residual above Window");
        auto bad_partition = make<Window>(Window::WindowExpressions{output},Expression::Children{make<Literal>(duckdb::Value::INTEGER(1))},SortOrder::Ordering{},f.input);
        auto unsupported = f.joined(bad_partition,anti,key);
        check(rule->apply(unsupported) == unsupported,"computed partition expression blocks Window pushdown");
        auto sort = make<Sort>(SortOrder::Ordering{make<SortOrder>(f.a,SortDirection::ascending())},true,f.input);
        auto sorted = f.joined(sort,anti,key);
        check(as<Join>(as<Sort>(rule->apply(sorted))->child())->left() == f.input,"permitted Sort unary pushes semi/anti");
        auto repartition = make<Repartition>(3,true,f.input);
        check(!as<Join>(as<Repartition>(rule->apply(f.joined(repartition,anti)))->child())->condition(),"allowed unary handles empty condition");
        auto limit = make<LocalLimit>(make<Literal>(duckdb::Value::INTEGER(3)),f.input);
        auto limited = f.joined(limit,anti,key);
        check(rule->apply(limited) == limited,"Limit absent from source whitelist retains join above it");
        auto z = make<AttributeReference>("expanded",duckdb::LogicalType::INTEGER);
        auto expand = make<Expand>(Expand::Projections{{f.a,f.b}},LogicalPlan::Attributes{f.a,z},f.input);
        auto expanded = f.joined(expand,anti,make<And>(key,make<IsNotNull>(z)));
        if (anti) check(rule->apply(expanded) == expanded,"anti generic unary partial remains unchanged");
        else check(bool(cast<const Expand>(as<Filter>(rule->apply(expanded))->child())),"semi Expand output residual remains above operator");
    }
}
void join_directions() {
    Fixture f; auto rule=make<PushLeftSemiLeftAntiThroughJoin>();
    auto parent_hint = f.hint; JoinHint child_hint{HintInfo{SHUFFLE_HASH},HintInfo{SHUFFLE_MERGE}};
    for (bool anti : {false,true}) for (int kind = 0; kind < 5; ++kind) for (bool child_has_condition : {false,true}) {
        JoinType::Ptr type;
        if (kind == 0) type = make<Inner>();
        if (kind == 1) type = make<Cross>();
        if (kind == 2) type = make<LeftOuter>();
        if (kind == 3) type = make<RightOuter>();
        if (kind == 4) type = make<FullOuter>();
        std::optional<Expr> child_condition = child_has_condition ? std::optional<Expr>(equal(f.a,f.e)) : std::nullopt;
        auto child = make<Join>(f.input,f.third,type,child_condition,child_hint);
        for (int direction = 0; direction < 4; ++direction) {
            std::optional<Expr> condition;
            if (direction == 1) condition = equal(f.a,f.d);
            if (direction == 2) condition = equal(f.e,f.d);
            if (direction == 3) condition = make<And>(equal(f.a,f.d),equal(f.e,f.d));
            auto original = f.joined(child,anti,condition);
            const bool to_right = direction == 2 || (direction == 0 && kind == 3);
            const bool allowed = kind != 4 && direction != 3 && !(to_right && kind == 2) && !(!to_right && kind == 3);
            auto actual = rule->apply(original);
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
    struct GCArgs {};friend struct NodeFactory<Batch>;static GCArgs prepare(PlanningOwnerAccess &) {return {};}
public:Batch(PlanningOwnerAccess &access,GCArgs &&) noexcept : RuleExecutor(access) {}
protected:
    std::string name() const override { return "SemiAntiSourceBatchFixture"; }
    std::vector<RuleExecutor<LogicalPlan>::Batch> batches() const override {
        return {{"Filter Pushdown",fixed_point(10),{make<CombineFilters>(),make<PushPredicateThroughNonJoin>(),
            make<PushDownLeftSemiAntiJoin>(),make<PushLeftSemiLeftAntiThroughJoin>(),
            make<BooleanSimplification>(),make<CollapseProject>()}}};
    }
};
void combined_batch() {
    Fixture f;auto executor=make<Batch>();
    auto first = make<Project>(Project::ProjectList{f.a,f.b},f.input);
    auto second = make<Project>(Project::ProjectList{f.a},first);
    auto sort = make<Sort>(SortOrder::Ordering{make<SortOrder>(f.a,SortDirection::ascending())},true,second);
    auto original = f.joined(sort,false,equal(f.a,f.d));
    auto actual = as<Sort>(executor->execute(original));
    auto project = as<Project>(actual->child()); auto join = as<Join>(project->child());
    check(join->left() == f.input && join->right() == f.right && project->project_list().size() == 1,
        "source six-rule FixedPoint combines unary/project pushdown and CollapseProject");
    check(executor->execute(actual)->fast_equals(*actual),"combined source batch reaches stable plan");
    same_output(original,actual);
}
}

TEST(CatalystLeftSemiAntiPushdown, ProjectAndUnion) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        duckdb::DuckDB database(nullptr);
        duckdb::Connection connection(database);
        project_and_union();
    });
}

TEST(CatalystLeftSemiAntiPushdown, Aggregates) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        duckdb::DuckDB database(nullptr);
        duckdb::Connection connection(database);
        aggregates(connection);
    });
}

TEST(CatalystLeftSemiAntiPushdown, WindowAndUnary) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        duckdb::DuckDB database(nullptr);
        duckdb::Connection connection(database);
        window_and_unary();
    });
}

TEST(CatalystLeftSemiAntiPushdown, JoinDirections) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        duckdb::DuckDB database(nullptr);
        duckdb::Connection connection(database);
        join_directions();
    });
}

TEST(CatalystLeftSemiAntiPushdown, CombinedBatch) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        duckdb::DuckDB database(nullptr);
        duckdb::Connection connection(database);
        combined_batch();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
