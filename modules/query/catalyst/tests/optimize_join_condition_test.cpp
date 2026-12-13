#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/optimize_join_condition.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"

// Spark 4.0.1 / 29434ea: OptimizeJoinCondition.scala and its suite.
// Extra context eligibility is the explicitly approved native adaptation.
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
using Expr = Expression::Ptr;
using LP = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *fragment) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(fragment) == std::string::npos) {
            throw std::runtime_error(std::string("unexpected rejection: ") + error.what());
        }
        return;
    }
    throw std::runtime_error("expected explicit rejection");
}
// Describes volatile evaluation only; never substitutes for a native evaluator.
class Volatile final : public UnevaluableExpression<UnaryExpression> {
public:
private:
    struct GCArgs{PreparedOrigin origin;UnaryLike<Expression>::PreparedChildren children;std::tuple<>fields;};friend struct NodeFactory<Volatile>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child){return {capture_origin(),prepare_children(access,{std::move(child)}),{}};}
public:
    Volatile(PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnevaluableExpression<UnaryExpression>(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{UnevaluableExpression<UnaryExpression>::Trace(v);fields_.Trace(v);}
    bool deterministic() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "VolatileFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return make<Volatile>(children.at(0)); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:PlanningFields<>fields_;
};
class Executor final:public RuleExecutor<LogicalPlan> {
    using Factory=OptimizeJoinCondition::EqualityFactory;using Stored=typename FieldCodec<Factory>::Stored;
    struct GCArgs{std::tuple<Stored>fields;};friend struct NodeFactory<Executor>;
    static GCArgs prepare(PlanningOwnerAccess &access,Factory factory){return {{FieldCodec<Factory>::store(access,std::move(factory))}};}
public:
    Executor(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "OptimizeJoinConditionFixture";}
    std::vector<Batch>batches()const override{auto access=CurrentAccess::get();return {{"Optimize join condition",fixed_point(1),{make<OptimizeJoinCondition>(FieldRead<Stored>::read(access,fields_.get<0>()))}}};}
private:PlanningFields<Stored>fields_;
};
// Source-supported defaultBatches extension used only to exercise real exclusion.
class ExclusionFixture final:public Optimizer {
    using Factory=OptimizeJoinCondition::EqualityFactory;using Stored=typename FieldCodec<Factory>::Stored;
    struct GCArgs{BaseGCArgs base;std::tuple<Stored>fields;};friend struct NodeFactory<ExclusionFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,Factory factory,OptimizerSettings settings){return {prepare_base(access,{},std::move(settings)),{FieldCodec<Factory>::store(access,std::move(factory))}};}
public:
    ExclusionFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
    std::vector<Batch>default_batches()const override{auto access=CurrentAccess::get();return {{"Optimize join condition",fixed_point(1),{make<OptimizeJoinCondition>(FieldRead<Stored>::read(access,fields_.get<0>()))}}};}
private:PlanningFields<Stored>fields_;
};
class Unassembled final:public Optimizer {
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<Unassembled>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access,{})};}
public:Unassembled(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)){}
};
class BindCount final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int>fields;};friend struct NodeFactory<BindCount>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:
    BindCount(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void increment()const{++fields_.get<0>();}int value()const{return fields_.get<0>();}
private:mutable PlanningFields<int>fields_;
};
struct Fixture {
    duckdb::DuckDB database{nullptr};
    lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    std::shared_ptr<duckdb::Connection>connection=lease.get();
    AttributePtr a = make<AttributeReference>("key",duckdb::LogicalType::INTEGER);
    AttributePtr b = make<AttributeReference>("key",duckdb::LogicalType::INTEGER);
    lemo::CatalystExpressionCompiler compiler{*connection,AttributeSeq({a,b})};
    LP left = make<LocalRelation>(LogicalPlan::Attributes{a});
    LP right = make<LocalRelation>(LogicalPlan::Attributes{b});
    PlanningBorrow<const BindCount> binds=make<BindCount>();
    OptimizeJoinCondition::EqualityFactory factory(){
        using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,AttributePtr,AttributePtr,PlanningBorrow<const BindCount>>;
        return closure<OptimizeJoinCondition::EqualityFactory>(Captures{qualify_native(lease),a,b,binds},[](PlanningOwnerAccess &,const Captures &captures,const Expr &l,const Expr &r){
            std::get<3>(captures)->increment();return planning_cast<const EqualNullSafe>(lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({std::get<1>(captures),std::get<2>(captures)})).bind_comparison(make<EqualNullSafe>(l,r)));
        });
    }
    Expr pattern(const Expr &l,const Expr &r,bool reverse_or=false,bool reverse_null=false) {
        auto equal = compiler.bind_comparison(make<EqualTo>(l,r));
        Expr both = make<And>(make<IsNull>(reverse_null?r:l),
            make<IsNull>(reverse_null?l:r));
        return reverse_or ? Expr(make<Or>(both,equal)) : Expr(make<Or>(equal,both));
    }
    auto join(Expr condition,JoinType::Ptr type=make<Inner>()) {
        return make<Join>(left,right,std::move(type),condition,
            JoinHint{HintInfo{BROADCAST},HintInfo{SHUFFLE_MERGE}});
    }
};
auto result(const LP &plan) {
    auto join=planning_cast<const Join>(plan);
    check(bool(join),"result Join"); return join;
}
void source_shapes() {
    Fixture f; auto executor=make<Executor>(f.factory()); auto rule=make<OptimizeJoinCondition>(f.factory());
    std::vector<JoinType::Ptr> types{make<Inner>(),make<Cross>(),
        make<LeftOuter>(),make<RightOuter>(),make<FullOuter>(),
        make<LeftSemi>(),make<LeftAnti>(),make<LeftSingle>()};
    TreeNodeTag<std::string> tag{"join-condition-test"};
    for (const auto &type:types) for (bool swap_or:{false,true}) for (bool swap_null:{false,true}) {
        auto input=f.join(f.pattern(f.a,f.b,swap_or,swap_null),type);
        input->set_tag_value(tag,std::string("join"));
        auto output=result(executor->execute(input));
        auto equal=planning_cast<const EqualNullSafe>(*output->condition());
        check(equal && equal->resolved() && equal->left()==f.a && equal->right()==f.b,"native null-safe equality preserves operands");
        check(output->left()==f.left && output->right()==f.right && output->join_type()==type &&
            output->hint()==input->hint() && output->same_output(*input),"join identity/output/type/hints retained");
        check(output->get_tag_value(tag)==input->get_tag_value(tag),"plan tags retained");
        check(rule->apply(output)==output && input->condition()!=output->condition(),"stable result and immutable input");
    }
    auto target=f.pattern(f.a,f.b);
    // Bound clone has the same ExprId: semantic matching must not require pointer identity.
    auto equal=f.compiler.bind_comparison(make<EqualTo>(f.a,f.b));
    auto cloned=make<Or>(equal,make<And>(make<IsNull>(f.a->clone()),make<IsNull>(f.b)));
    check(bool(planning_cast<const EqualNullSafe>(*result(rule->apply(f.join(cloned)))->condition())),"semantic attribute clone matches");
    auto third=make<AttributeReference>("key",duckdb::LogicalType::INTEGER);
    auto different=make<Or>(equal,make<And>(make<IsNull>(third),make<IsNull>(f.b)));
    auto untouched=f.join(make<Not>(different));
    int before=f.binds->value();
    check(rule->apply(untouched)==untouched && f.binds->value()==before,"same name with different ExprId never matches even under NOT");
    auto no_condition=make<Join>(f.left,f.right,make<Inner>());
    check(rule->apply(no_condition)==no_condition && rule->apply(f.left)==f.left,"unmatched plans unchanged");
    auto filter=make<Filter>(target,f.left);
    check(rule->apply(filter)==filter,"rule does not rewrite non-Join expressions");
}
void contexts_and_failures() {
    Fixture f; auto rule=make<OptimizeJoinCondition>(f.factory());
    auto target=f.pattern(f.a,f.b);
    for (const Expr &context:std::vector<Expr>{make<Not>(target),make<IsNull>(target),
            make<If>(target,Literal::true_literal(),Literal::false_literal())}) {
        int before=f.binds->value();
        rejects([&]{rule->apply(f.join(context));},"ancestor context");
        check(f.binds->value()==before,"qualification rejects before native construction");
    }
    auto mixed=make<And>(target,make<Not>(target));
    rejects([&]{rule->apply(f.join(mixed));},"ancestor context");
    check(f.binds->value()==0,"later forbidden target cannot trigger earlier binding");
    auto volatile_sibling=make<Volatile>(Literal::true_literal());
    rejects([&]{rule->apply(f.join(make<And>(target,volatile_sibling)));},"deterministic");
    auto unbound=make<EqualTo>(f.a,f.b);
    rejects([&]{rule->apply(f.join(make<And>(target,unbound)));},"resolved deterministic nonthrowing");
    auto bad=make<Cast>(make<Literal>(duckdb::Value("bad")),duckdb::LogicalType::INTEGER);
    auto cast=f.compiler.bind_cast(bad);
    auto comparison=f.compiler.bind_comparison(make<EqualTo>(cast,f.a));
    check(comparison->throwable(),"native cast error fact");
    rejects([&]{rule->apply(f.join(make<And>(target,comparison)));},"nonthrowing");
    auto absent=make<OptimizeJoinCondition>();
    rejects([&]{absent->apply(f.join(target));},"unavailable");
    check(absent->apply(f.left)==f.left,"missing provider irrelevant without target");
    auto null_result=make<OptimizeJoinCondition>(closure<OptimizeJoinCondition::EqualityFactory>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &,const Expr &)->PlanningBorrow<const EqualNullSafe>{return {};}));
    rejects([&]{null_result->apply(f.join(target));},"invalid native");
    auto unbound_result=make<OptimizeJoinCondition>(closure<OptimizeJoinCondition::EqualityFactory>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &l,const Expr &r){return make<EqualNullSafe>(l,r);}));
    rejects([&]{unbound_result->apply(f.join(target));},"invalid native");
    auto wrong=make<OptimizeJoinCondition>(closure<OptimizeJoinCondition::EqualityFactory>(std::tuple{f.factory()},[](PlanningOwnerAccess &,const std::tuple<OptimizeJoinCondition::EqualityFactory> &captures,const Expr &l,const Expr &r){return std::get<0>(captures)(r,l);}));
    rejects([&]{wrong->apply(f.join(target));},"invalid native");
    auto failing=make<OptimizeJoinCondition>(closure<OptimizeJoinCondition::EqualityFactory>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &,const Expr &)->PlanningBorrow<const EqualNullSafe>{throw std::runtime_error("bind failure");}));
    rejects([&]{failing->apply(f.join(target));},"bind failure");
    rejects([&]{rule->apply({});},"null plan");
    OptimizerSettings settings;
    {
        using Conf = lemo::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.OptimizeJoinCondition");
        Conf::with_existing_conf(excluded_conf, [&] {
            auto disabled=make<ExclusionFixture>(f.factory(),settings);
            auto original=f.join(make<Not>(target));
            check(disabled->execute(original)==original,"real optional exclusion retains unmodified legal condition");
        });
    }
    auto full=make<Unassembled>();
    rejects([&]{full->execute(f.join(target));},"default batches require query-owned OptimizerServices");

}
void condition_lifetime_and_native_sql() {
    Fixture f;
    auto rule = make<OptimizeJoinCondition>(f.factory());
    const std::vector<duckdb::Value> values{duckdb::Value(duckdb::LogicalType::INTEGER),
        duckdb::Value::INTEGER(0), duckdb::Value::INTEGER(1)};
    for (const auto &left : values) for (const auto &right : values) {
        auto reference = f.connection->Query(
            "SELECT (l=r OR (l IS NULL AND r IS NULL)) IS TRUE, (l=r) IS TRUE "
            "FROM (SELECT ?::INTEGER AS l, ?::INTEGER AS r) t", left, right);
        check(!reference->HasError(), "independent native join-condition SQL succeeds");
        auto row = reference->Fetch();
        check(row && row->size() == 1, "independent native join-condition SQL returns one row");
        for (bool with_or : {true, false}) {
            auto l = make<Literal>(left);
            auto r = make<Literal>(right);
            Expr condition = with_or ? f.pattern(l, r) :
                Expr(f.compiler.bind_comparison(make<EqualTo>(l, r)));
            auto input = f.join(condition);
            const auto before = f.binds->value();
            auto output = result(rule->apply(input));
            const auto output_condition = output->condition();
            check(output_condition.has_value(), "condition survives optional getter lifetime");
            const auto actual = f.compiler.evaluate_constant(*output_condition);
            const bool accepted = !actual.IsNull() && actual.GetValue<bool>();
            const bool expected = row->GetValue(with_or ? 0 : 1, 0).GetValue<bool>();
            check(accepted == expected, "rule TRUE acceptance matches independent native SQL");
            check(f.binds->value() == before + (with_or ? 1 : 0),
                "only matching OR condition calls native equality factory exactly once");
            if (with_or) {
                auto replacement = planning_cast<const EqualNullSafe>(*output_condition);
                check(replacement && replacement->left() == l && replacement->right() == r,
                    "OR rewrite retains actual operand identity after optional getter returns");
                check(*input->condition() == condition, "OR rewrite preserves original condition identity");
            } else {
                check(output == input && *output_condition == condition,
                    "non-OR Join preserves exact plan and condition without binding");
            }
        }
    }
}
void native_truth() {
    Fixture f; auto rule=make<OptimizeJoinCondition>(f.factory());
    const std::vector<duckdb::Value> values{duckdb::Value(duckdb::LogicalType::INTEGER),duckdb::Value::INTEGER(0),duckdb::Value::INTEGER(1)};
    const std::vector<Expr> booleans{Literal::true_literal(),Literal::false_literal(),make<Literal>(duckdb::Value(duckdb::LogicalType::BOOLEAN))};
    auto qualifies=[](const duckdb::Value &v){return !v.IsNull() && v.GetValue<bool>();};
    for(const auto &l:values) for(const auto &r:values) for(const auto &b:booleans) for(int shape=0;shape<5;++shape) {
        auto target=f.pattern(make<Literal>(l),make<Literal>(r));
        Expr before=target;
        if(shape==1) before=make<And>(target,b);
        if(shape==2) before=make<And>(b,target);
        if(shape==3) before=make<Or>(target,b);
        if(shape==4) before=make<And>(make<Or>(b,target),make<Or>(target,b));
        auto after=*result(rule->apply(f.join(before)))->condition();
        check(qualifies(f.compiler.evaluate_constant(before))==qualifies(f.compiler.evaluate_constant(after)),
            "real native TRUE acceptance retained through qualified positive paths");
    }
}
}

TEST(OptimizeJoinCondition, SourceShapes) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { source_shapes(); });
}

TEST(OptimizeJoinCondition, ContextsAndFailures) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { contexts_and_failures(); });
}

TEST(OptimizeJoinCondition, ConditionLifetimeAndNativeSql) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { condition_lifetime_and_native_sql(); });
}

TEST(OptimizeJoinCondition, NativeTruth) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { native_truth(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
