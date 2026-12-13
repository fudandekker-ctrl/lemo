#include "gtest_runner.hpp"
#include "lemo/catalyst/optimizer/eliminate_outer_join.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_join.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>

// Fixed Spark 4.0.1 / 29434ea: joins.scala:158-238,
// OuterJoinEliminationSuite and AggregateOptimizeSuite:110-219.
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *message) {
    bool caught = false; try { action(); } catch (const std::logic_error &) { caught = true; }
    check(caught, message);
}
template<class T> auto as(LP plan) {
    auto node = planning_cast<const T>(plan); check(bool(node), "unexpected logical node"); return node;
}
class Volatile final : public UnaryExpression {
public:
private:
    struct GCArgs{PreparedOrigin origin;UnaryLike<Expression>::PreparedChildren children;std::tuple<>fields;};friend struct NodeFactory<Volatile>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child){return {capture_origin(),prepare_children(access,{std::move(child)}),{}};}
public:
    Volatile(PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{UnaryExpression::Trace(v);fields_.Trace(v);}
    bool deterministic() const override { return false; }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    std::string node_name() const override { return "VolatileOuterJoinFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return make<Volatile>(children.at(0)); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:PlanningFields<>fields_;
};
struct Fixture {
    AttributePtr a = make<AttributeReference>("a",duckdb::LogicalType::INTEGER,true);
    AttributePtr b = make<AttributeReference>("b",duckdb::LogicalType::INTEGER,true);
    LP left = make<LocalRelation>(LogicalPlan::Attributes{a});
    LP right = make<LocalRelation>(LogicalPlan::Attributes{b});
    lemo::CatalystExpressionCompiler compiler;
    EliminateOuterJoinOptions options;
    explicit Fixture(lemo::NativePlanningConnection lease):compiler(*lease.get(),AttributeSeq({a,b})){
        using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,AttributePtr,AttributePtr>;
        options.evaluate=closure<ConstantEvaluator>(Captures{qualify_native(lease),a,b},[](PlanningOwnerAccess &,const Captures &captures,const Expr &expression){return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({std::get<1>(captures),std::get<2>(captures)})).evaluate_for_folding(expression);});
        options.constraints.constraint_propagation_enabled = false;
    }
    auto joined(JoinType::Ptr type, LP l = {}, LP r = {}, std::optional<Expr> condition = {}) {
        return make<Join>(l ? l : left,r ? r : right,std::move(type),std::move(condition),
            JoinHint{HintInfo{BROADCAST},HintInfo{SHUFFLE_HASH}});
    }
    auto filtered(JoinType::Ptr type, Expr predicate) { return make<Filter>(std::move(predicate),joined(std::move(type))); }
};
class Batch final:public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<EliminateOuterJoinOptionsStored>fields;};friend struct NodeFactory<Batch>;
    static GCArgs prepare(PlanningOwnerAccess &access,EliminateOuterJoinOptions options){return {{FieldCodec<EliminateOuterJoinOptions>::store(access,std::move(options))}};}
public:
    Batch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "OuterJoinSourceBatchFixture";}
    std::vector<RuleExecutor<LogicalPlan>::Batch>batches()const override{auto access=CurrentAccess::get();return {{"outer join",once,{make<EliminateOuterJoin>(FieldRead<EliminateOuterJoinOptionsStored>::read(access,fields_.get<0>())),make<PushPredicateThroughJoin>()}}};}
private:PlanningFields<EliminateOuterJoinOptionsStored>fields_;
};
class Calls final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<size_t>fields;};friend struct NodeFactory<Calls>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:
    Calls(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void increment()const{++fields_.get<0>();}void reset()const{fields_.get<0>()=0;}size_t value()const{return fields_.get<0>();}
private:mutable PlanningFields<size_t>fields_;
};
void filter_contracts(lemo::NativePlanningConnection lease) {
    Fixture f(lease); auto rule=make<EliminateOuterJoin>(f.options);
    auto left_pred = make<IsNotNull>(f.a), right_pred = make<IsNotNull>(f.b);
    struct Case { JoinType::Ptr type; Expr predicate; std::string expected; };
    for (const auto &item : std::vector<Case>{
            {make<FullOuter>(),make<And>(left_pred,right_pred),"INNER"},
            {make<FullOuter>(),left_pred,"LEFT OUTER"},
            {make<FullOuter>(),right_pred,"RIGHT OUTER"},
            {make<RightOuter>(),left_pred,"INNER"},
            {make<LeftOuter>(),right_pred,"INNER"}}) {
        auto original = f.filtered(item.type,item.predicate); auto result = as<Filter>(rule->apply(original));
        auto join = as<Join>(result->child()), old_join = as<Join>(original->child());
        check(join->join_type()->sql() == item.expected, "source join-type reduction");
        check(result->condition() == item.predicate && join->left() == f.left && join->right() == f.right &&
            join->hint() == old_join->hint(), "condition/input/hint identity preserved");
        check(result->output()[0]->expr_id() == f.a->expr_id() && result->output()[1]->expr_id() == f.b->expr_id(),
            "nullability change preserves column identities");
        check(rule->apply(result)->fast_equals(*result), "repeat application stable");
    }
    for (const auto &predicate : Expression::Children{
            make<IsNull>(f.b),make<Or>(left_pred,right_pred),
            make<IsNotNull>(make<Coalesce>(Expression::Children{f.a,f.b})),
            make<Volatile>(right_pred), make<Exists>(f.right),
            make<Exists>(f.right,Expression::Children{f.a})}) {
        auto input = f.filtered(make<FullOuter>(),predicate);
        check(rule->apply(input) == input, "non-rejecting/mixed/nondeterministic/subquery predicates retain outer join");
    }
    auto batch=make<Batch>(f.options); auto input = f.filtered(make<FullOuter>(),make<And>(left_pred,right_pred));
    auto result = as<Join>(batch->execute(input));
    check(dynamic_cast<const Inner *>(&*result->join_type()) && as<Filter>(result->left())->condition() == left_pred &&
        as<Filter>(result->right())->condition() == right_pred,"source Once batch reduces then pushes predicates to real children");
    // Native execution errors are recoverable; binding/config/internal errors are not.
    auto invalid = f.compiler.bind_cast(make<Cast>(make<Literal>(duckdb::Value("invalid integer")),duckdb::LogicalType::INTEGER));
    auto throwing = make<IsNull>(make<If>(right_pred,
        make<Literal>(duckdb::Value::INTEGER(1)),invalid));
    auto error_input = f.filtered(make<LeftOuter>(),throwing);
    check(rule->apply(error_input) == error_input, "recoverable native null-input error retains original join");
    auto unavailable = f.options; unavailable.evaluate=closure<ConstantEvaluator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &){return ConstantEvaluation::not_foldable();});
    auto candidate = f.filtered(make<LeftOuter>(),right_pred);
    check(make<EliminateOuterJoin>(unavailable)->apply(candidate) == candidate, "native nonconstant probe proves nothing");
    // RuleId ineffective markers belong to a query/configuration; do not reuse
    // an old plan when changing the service in this error-boundary fixture.
    unavailable.evaluate=closure<ConstantEvaluator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &)->ConstantEvaluation{throw std::logic_error("missing native binding");});
    rejects([&]{ make<EliminateOuterJoin>(unavailable)->apply(f.filtered(make<LeftOuter>(),right_pred)); },"binding/config error must propagate");
    unavailable.evaluate=closure<ConstantEvaluator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &){return ConstantEvaluation::evaluated(duckdb::Value::INTEGER(0));});
    rejects([&]{ make<EliminateOuterJoin>(unavailable)->apply(f.filtered(make<LeftOuter>(),right_pred)); },"nonboolean evaluator result is contract error");
    auto nonnullable = make<AttributeReference>("n",duckdb::LogicalType::INTEGER,false);
    auto guarded = make<Filter>(make<IsNotNull>(nonnullable),f.joined(make<LeftOuter>(),{},
        make<LocalRelation>(LogicalPlan::Attributes{nonnullable})));
    rejects([&]{ rule->apply(guarded); },"unqualified nonnullable source getter path explicitly rejected");
}
void lazy_and_constraints(lemo::NativePlanningConnection lease) {
    Fixture f(lease); auto options=f.options;auto calls=make<Calls>();
    using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,AttributePtr,AttributePtr,PlanningBorrow<const Calls>>;
    options.evaluate=closure<ConstantEvaluator>(Captures{qualify_native(lease),f.a,f.b,calls},[](PlanningOwnerAccess &,const Captures &captures,const Expr &expression){std::get<3>(captures)->increment();return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({std::get<1>(captures),std::get<2>(captures)})).evaluate_for_folding(expression);});
    auto a = make<IsNotNull>(f.a), b = make<IsNotNull>(f.b);
    auto mixed = make<And>(a,b);
    auto rule=make<EliminateOuterJoin>(options);
    rule->apply(f.filtered(make<LeftOuter>(),mixed)); check(calls->value() == 1,"LeftOuter evaluates only right-side exists");
    calls->reset(); rule->apply(f.filtered(make<RightOuter>(),mixed)); check(calls->value() == 1,"RightOuter evaluates only left-side exists");
    calls->reset(); rule->apply(f.filtered(make<FullOuter>(),mixed)); check(calls->value() == 2,"FullOuter probes each lazy side once");
    auto equality = f.compiler.bind_comparison(make<EqualTo>(f.a,f.b));
    auto cross = f.filtered(make<FullOuter>(),equality);
    check(rule->apply(cross) == cross,"disabled inference retains mixed-side predicate");
    auto inferred_options = f.options; inferred_options.constraints.constraint_propagation_enabled = true;
    auto fresh_cross = f.filtered(make<FullOuter>(),equality);
    auto inferred = as<Join>(as<Filter>(make<EliminateOuterJoin>(inferred_options)->apply(fresh_cross))->child());
    check(dynamic_cast<const Inner *>(&*inferred->join_type()),"real filter constraints supply both nonnull side predicates");
}
void aggregate_and_keys(lemo::NativePlanningConnection lease) {
    auto connection=lease.get();
    Fixture f(lease); auto rule=make<EliminateOuterJoin>(f.options);
    for (bool left : {true,false}) {
        const auto input = left ? f.left : f.right; const auto attr = left ? f.a : f.b;
        auto join = f.joined(left ? JoinType::Ptr(make<LeftOuter>()) : JoinType::Ptr(make<RightOuter>()));
        auto maximum = lemo::bind_native_max(*connection,attr)->to_aggregate_expression();
        auto sum_function = lemo::bind_native_sum(*connection,attr);
        auto distinct_sum = sum_function->to_aggregate_expression(true);
        auto sum = sum_function->to_aggregate_expression();
        for (const auto &call : {maximum,distinct_sum}) {
            auto alias = make<Alias>(call,"aggregate_result");
            auto aggregate = make<Aggregate>(Expression::Children{},Aggregate::AggregateList{alias},join);
            auto result = as<Aggregate>(rule->apply(aggregate));
            check(result->child() == input && result->aggregate_expressions() == aggregate->aggregate_expressions(),
                "duplicate-agnostic or DISTINCT aggregate retains result identity and removes unused side");
        }
        auto sensitive = make<Aggregate>(Expression::Children{},Aggregate::AggregateList{make<Alias>(sum,"s")},join);
        check(rule->apply(sensitive) == sensitive,"SUM multiplicity prevents removal");
        auto grouping = make<Aggregate>(Expression::Children{attr},Aggregate::AggregateList{attr},join);
        check(as<Aggregate>(rule->apply(grouping))->child() == input,"group-only removes duplicate-producing unused side");
        auto projected = make<Project>(Project::ProjectList{make<Alias>(attr,"renamed")},join);
        auto output = projected->output()[0];
        auto over_project = make<Aggregate>(Expression::Children{output},Aggregate::AggregateList{output},projected);
        auto result = as<Aggregate>(rule->apply(over_project));
        check(as<Project>(result->child())->child() == input && result->aggregate_expressions() == over_project->aggregate_expressions(),
            "aggregate across deterministic alias Project preserves both layers");
        auto volatile_project = make<Project>(Project::ProjectList{make<Alias>(make<Volatile>(attr),"v")},join);
        auto v = volatile_project->output()[0];
        auto unstable = make<Aggregate>(Expression::Children{v},Aggregate::AggregateList{v},volatile_project);
        check(rule->apply(unstable) == unstable,"non-deterministic intervening Project retains join");
    }
    auto unique = make<Aggregate>(Expression::Children{f.b},Aggregate::AggregateList{f.b},f.right);
    auto equality = make<EqualTo>(f.a,f.b);
    auto join = f.joined(make<LeftOuter>(),{},unique,equality);
    auto project = make<Project>(Project::ProjectList{f.a},join);
    check(as<Project>(rule->apply(project))->child() == f.left,"real distinct-key producer proves removable right side");
    auto both = make<Project>(Project::ProjectList{f.a,f.b},join);
    check(rule->apply(both) == both,"referencing nullable side prevents unique-key elimination");
    auto not_unique = make<Project>(Project::ProjectList{f.a},f.joined(make<LeftOuter>(),{},{},equality));
    check(rule->apply(not_unique) == not_unique,"missing unique key prevents removal");
    auto right_unique = make<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a},f.left);
    auto mirrored = make<Project>(Project::ProjectList{f.b},f.joined(make<RightOuter>(),right_unique,{},equality));
    check(as<Project>(rule->apply(mirrored))->child() == f.right,"unique left key removes RightOuter side");
    auto non_equi = make<Project>(Project::ProjectList{f.a},f.joined(make<LeftOuter>(),{},unique,
        make<GreaterThan>(f.a,f.b)));
    check(rule->apply(non_equi) == non_equi,"non-equi condition cannot prove at-most-one matching row");
    auto extra = make<AttributeReference>("extra",duckdb::LogicalType::INTEGER,true);
    auto two_columns = make<LocalRelation>(LogicalPlan::Attributes{f.b,extra});
    auto composite = make<Aggregate>(Expression::Children{f.b,extra},Aggregate::AggregateList{f.b,extra},two_columns);
    auto partial_key = make<Project>(Project::ProjectList{f.a},f.joined(make<LeftOuter>(),{},composite,equality));
    check(rule->apply(partial_key) == partial_key,"join keys must contain an entire distinct key");
    auto residual = make<And>(equality,make<IsNotNull>(f.b));
    auto with_residual = make<Project>(Project::ProjectList{f.a},f.joined(make<LeftOuter>(),{},unique,residual));
    check(as<Project>(rule->apply(with_residual))->child() == f.left,"extra residual condition does not invalidate uniqueness bound");
    auto disabled = f.options; disabled.distinct_keys.propagate_distinct_keys_enabled = false;
    auto fresh_unique = make<Aggregate>(Expression::Children{f.b},Aggregate::AggregateList{f.b},f.right);
    auto no_propagation = make<Project>(Project::ProjectList{f.a},f.joined(make<LeftOuter>(),{},fresh_unique,equality));
    check(make<EliminateOuterJoin>(disabled)->apply(no_propagation) == no_propagation,"distinct-key switch disables unique-side proof");
    auto both_sides = make<Aggregate>(Expression::Children{f.a,f.b},Aggregate::AggregateList{f.a,f.b},
        f.joined(make<LeftOuter>()));
    check(rule->apply(both_sides) == both_sides,"aggregate references on discarded side prevent removal");

}
}

namespace {
template<class Scenario>
void with_fixture(Scenario scenario) {
    duckdb::DuckDB database(nullptr);
    auto lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        scenario(lease);
    });
}
} // namespace

TEST(OuterJoinElimination, FilterContracts) {
    with_fixture([](auto &lease) { filter_contracts(lease); });
}

TEST(OuterJoinElimination, LazyAndConstraints) {
    with_fixture([](auto &lease) { lazy_and_constraints(lease); });
}

TEST(OuterJoinElimination, AggregateAndKeys) {
    with_fixture([](auto &lease) { aggregate_and_keys(lease); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
