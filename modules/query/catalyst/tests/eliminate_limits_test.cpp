#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/eliminate_limits.hpp"
#include "lemo/catalyst/optimizer/limit_push_down.hpp"
#include "lemo/catalyst/optimizer/push_projection_through_limit.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/native_planning/catalyst_least.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "gtest_runner.hpp"
#include <limits>

// Spark 4.0.1 / 29434ea: Optimizer.scala2123-2146, CombiningLimitsSuite,
// OptimizeLimitZeroSuite, PushProjectionThroughLimitSuite, LimitPushdownSuite.
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class T> auto as(const LP &plan) {
    auto result = cast<const T>(plan); check(bool(result), "unexpected plan"); return result;
}
template<class F> void rejects(F action, const char *part) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(part) == std::string::npos)
            throw std::runtime_error(std::string("expected rejection containing ") + part + ": " + e.what());
        return; }
    throw std::runtime_error("expected rejection");
}
auto literal(int n) { return make<Literal>(duckdb::Value::INTEGER(n)); }
// Describes explicit bounds only; not measured data or a substitute executor.
class Source final : public LeafNode {
    using StoredOutput=std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs{PreparedOrigin origin;LeafLike<LogicalPlan>::PreparedChildren children;std::tuple<StoredOutput,std::optional<int64_t>,std::optional<int64_t>>fields;};friend struct NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attributes output,std::optional<int64_t> total={},std::optional<int64_t> partition={}){StoredOutput stored;for(const auto &a:output)stored.push_back(access.member(a));return {capture_origin(),prepare_children(access,{}),{std::move(stored),total,partition}};}
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{auto access=CurrentAccess::get();Attributes result;for(const auto &a:fields_.get<0>())result.push_back(access.local(a));return result;}
    std::optional<int64_t>max_rows()const override{return fields_.get<1>();}
    std::optional<int64_t>max_rows_per_partition()const override{return fields_.get<2>();}
    std::string node_name()const override{return "LimitBoundFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"leaf children");return make<Source>(output(),max_rows(),max_rows_per_partition());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"leaf expressions");return make<Source>(output(),max_rows(),max_rows_per_partition());}
    bool same_parameters(const LogicalPlan &other)const override{const auto &source=static_cast<const Source &>(other);const auto a=output(),b=source.output();if(max_rows()!=source.max_rows()||max_rows_per_partition()!=source.max_rows_per_partition()||a.size()!=b.size())return false;for(size_t i=0;i<a.size();++i)if(!a[i]->fast_equals(*b[i]))return false;return true;}
    size_t parameter_hash()const override{return fields_.get<0>().size();}
private:PlanningFields<StoredOutput,std::optional<int64_t>,std::optional<int64_t>>fields_;
};
class Probe final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int,int,cppgc::Member<const Expression>,cppgc::Member<const Expression>>fields;};friend struct NodeFactory<Probe>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{0,0,nullptr,nullptr}};}
public:
    Probe(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void evaluate()const{++fields_.get<0>();}int evaluations()const{return fields_.get<0>();}
    void bind(const Expr &inner,const Expr &outer)const{auto access=CurrentAccess::get();++fields_.get<1>();fields_.get<2>()=access.member(inner);fields_.get<3>()=access.member(outer);}
    int bindings()const{return fields_.get<1>();}
    Expr last_inner()const{auto access=CurrentAccess::get();return access.local(fields_.get<2>());}
    Expr last_outer()const{auto access=CurrentAccess::get();return access.local(fields_.get<3>());}
private:mutable PlanningFields<int,int,cppgc::Member<const Expression>,cppgc::Member<const Expression>>fields_;
};
struct Fixture {
    duckdb::DuckDB database{nullptr};
    lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    std::shared_ptr<duckdb::Connection> connection=lease.get();
    AttributePtr a=make<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    lemo::CatalystExpressionCompiler compiler{*connection,AttributeSeq({a})};
    LP unknown=make<Source>(LogicalPlan::Attributes{a});
    PlanningBorrow<const Probe> state=make<Probe>();
    EliminateLimitsOptions options(){
        using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,PlanningBorrow<const Probe>,AttributePtr>;
        Captures captures{qualify_native(lease),state,a};EliminateLimitsOptions o;
        o.evaluate=closure<ConstantEvaluator>(captures,[](PlanningOwnerAccess &,const Captures &captures,const Expr &e){std::get<1>(captures)->evaluate();return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({std::get<2>(captures)})).evaluate_for_folding(e);});
        o.bind_least=closure<EliminateLimitsOptions::LeastBinder>(captures,[](PlanningOwnerAccess &,const Captures &captures,const PlanningBorrow<const Least> &e){std::get<1>(captures)->bind(e->children()[0],e->children()[1]);return lemo::bind_native_least(*std::get<0>(captures).get().get(),e);});
        return o;
    }
};
class Executor final:public RuleExecutor<LogicalPlan> {
    using Rules=std::vector<cppgc::Member<const Rule<LogicalPlan>>>;
    struct GCArgs{std::tuple<Rules>fields;};friend struct NodeFactory<Executor>;
    static GCArgs prepare(PlanningOwnerAccess &access,std::vector<PlanningBorrow<const Rule<LogicalPlan>>> rules){Rules stored;for(const auto &r:rules)stored.push_back(access.member(r));return {{std::move(stored)}};}
public:
    Executor(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "EliminateLimitsFixture";}
    std::vector<Batch>batches()const override{auto access=CurrentAccess::get();std::vector<PlanningBorrow<const Rule<LogicalPlan>>>rules;for(const auto &r:fields_.get<0>())rules.push_back(access.local(r));return {{"limit rules",fixed_point(100),std::move(rules)}};}
private:PlanningFields<Rules>fields_;
};
// Source-supported defaultBatches fixture exercises real optional exclusion;
// it does not replace the unassembled production default rule sequence.
class ExclusionFixture final:public Optimizer {
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<ExclusionFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,OptimizerSettings settings){return {prepare_base(access,{},std::move(settings))};}
public:
    ExclusionFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)){}
    std::vector<Batch>default_batches()const override{return {{"limit rules",fixed_point(10),{make<EliminateLimits>()}}};}
};
class FullDefaultFixture final:public Optimizer {
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<FullDefaultFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access,{})};}
public:
    FullDefaultFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)){}
};
void bounds_and_zero() {
    Fixture f; auto rule=make<EliminateLimits>(f.options());
    for (int n : {5,10,20}) for (int kind=0;kind<3;++kind) {
        auto child=make<Source>(LogicalPlan::Attributes{f.a},10,1);
        LP input=kind==0 ? LP(Limit::apply(literal(n),child)) : kind==1 ? LP(make<GlobalLimit>(literal(n),child)) : LP(make<LocalLimit>(literal(n),child));
        int before=f.state->evaluations(); auto output=rule->apply(input);
        check((kind<2 && n>=10) ? output==child : output==input, "only pair/Global eliminated at total upper bound");
        check(f.state->evaluations()-before==(kind<2?1:0), "standalone Local never evaluates nonzero bound for elimination");
    }
    auto unknown=Limit::apply(literal(20),f.unknown); int before=f.state->evaluations();
    check(rule->apply(unknown)==unknown && f.state->evaluations()==before,"unknown total bound cannot use partition knowledge or evaluate count");
    auto partition_only=make<Source>(LogicalPlan::Attributes{f.a},std::nullopt,1);
    auto partition_pair=Limit::apply(literal(20),partition_only);
    check(rule->apply(partition_pair)==partition_pair,"partition upper bound not a total proof");
    auto empty=make<Source>(LogicalPlan::Attributes{f.a},0);
    check(rule->apply(Limit::apply(literal(0),empty))==empty && rule->apply(make<GlobalLimit>(literal(0),empty))==empty,
        "redundant elimination precedes zero replacement and retains original child");
    auto streaming=make<LocalRelation>(LogicalPlan::Attributes{f.a},nullptr,true);
    for(int kind=0;kind<3;++kind) {
        LP input=kind==0 ? LP(Limit::apply(literal(0),f.unknown)) : kind==1 ? LP(make<GlobalLimit>(literal(0),f.unknown)) : LP(make<LocalLimit>(literal(0),streaming));
        auto result=as<LocalRelation>(rule->apply(input));
        check(result->output()==input->output() && result->max_rows()==0 && result->is_streaming()==(kind==2),"empty replacement schema/identity/streaming");
    }
    auto native_zero=cast<const Add>(lemo::bind_native_binary_arithmetic(*f.connection,make<Add>(literal(0),literal(0))));
    auto nonliteral_zero=make<LocalLimit>(native_zero,f.unknown);
    check(rule->apply(nonliteral_zero)==nonliteral_zero,"zero case is IntegerLiteral only, no invented folding");
    auto known=make<Source>(LogicalPlan::Attributes{f.a},2);
    auto two=cast<const Add>(lemo::bind_native_binary_arithmetic(*f.connection,make<Add>(literal(1),literal(1))));
    check(rule->apply(Limit::apply(two,known))==known,"foldable nonliteral count uses native evaluator when maxRows known");
    auto malformed=make<GlobalLimit>(literal(2),make<LocalLimit>(two,known));
    check(rule->apply(malformed)==malformed,"structurally unequal equal-value expressions do not form Limit pair");
    auto nonfold=make<GlobalLimit>(f.a,known);
    check(make<EliminateLimits>()->apply(nonfold)==nonfold,"nonfoldable guard skips evaluator (pre-analysis fixture only)");
    auto huge=make<Source>(LogicalPlan::Attributes{f.a},std::numeric_limits<int64_t>::max());
    auto retained=Limit::apply(literal(std::numeric_limits<int32_t>::max()),huge);
    check(rule->apply(retained)==retained,"total bounds are never narrowed from Long to Integer");
}
void combinations() {
    Fixture f; auto options=f.options(); auto rule=make<EliminateLimits>(options); auto five=literal(5),ten=literal(10);
    for(int kind=0;kind<3;++kind) {
        LP input=kind==0 ? LP(make<GlobalLimit>(five,make<GlobalLimit>(ten,f.unknown))) :
            kind==1 ? LP(make<LocalLimit>(five,make<LocalLimit>(ten,f.unknown))) :
            LP(Limit::apply(five,Limit::apply(ten,f.unknown)));
        TreeNodeTag<std::string> tag{"eliminate-limit-test"};input->set_tag_value(tag,std::string("outer"));
        int before=f.state->bindings(); auto output=rule->apply(input);
        check(f.state->bindings()==before+1 && f.state->last_inner()==ten && f.state->last_outer()==five,"all three merge cases bind Least(inner,outer) preserving source operand order");
        check(output->get_tag_value(tag)==input->get_tag_value(tag) && output->same_output(*input),"identity and outer tags retained");
        if(kind==1) { auto local=as<LocalLimit>(output); check(IntegerLiteral::unapply(*local->limit_expr())==5 && local->child()==f.unknown,"local/local merge"); }
        else { auto global=as<GlobalLimit>(output); check(IntegerLiteral::unapply(*global->limit_expr())==5,"global/pair merged literal");
            check((kind==0?global->child():as<LocalLimit>(global->child())->child())==f.unknown,"proper remaining layer count"); }
    }
    auto inner=Limit::apply(five,f.unknown); int before=f.state->bindings();
    check(rule->apply(Limit::apply(ten,inner))==inner && f.state->bindings()==before,"redundant outer pair returns inner before native Least binding");
    auto executor=make<Executor>(std::vector<PlanningBorrow<const Rule<LogicalPlan>>>{make<EliminateLimits>(options)});
    auto nested=Limit::apply(five,Limit::apply(literal(7),Limit::apply(literal(2),f.unknown)));
    auto final=as<GlobalLimit>(executor->execute(nested));
    check(IntegerLiteral::unapply(*final->limit_expr())==2 && as<LocalLimit>(final->child())->child()==f.unknown,"FixedPoint converges multiple complete pairs");
    auto alias=make<Alias>(f.a,"renamed");
    auto source=make<Source>(LogicalPlan::Attributes{f.a},20);
    auto original=Limit::apply(literal(15),make<Project>(Project::ProjectList{alias},Limit::apply(ten,source)));
    auto projection=make<Executor>(std::vector<PlanningBorrow<const Rule<LogicalPlan>>>{make<PushProjectionThroughLimit>(),make<EliminateLimits>(options)});
    auto projected=as<GlobalLimit>(projection->execute(original));
    auto project=as<Project>(as<LocalLimit>(projected->child())->child());
    check(IntegerLiteral::unapply(*projected->limit_expr())==10 && project->child()==source && project->project_list()[0]==alias,"source projection/limit real rule combination");
    auto u=make<Union>(LogicalPlan::Children{make<LocalLimit>(ten,f.unknown),make<LocalLimit>(literal(2),f.unknown)});
    auto pushdown=make<Executor>(std::vector<PlanningBorrow<const Rule<LogicalPlan>>>{make<LimitPushDown>(),make<EliminateLimits>(options)});
    auto pushed=as<Union>(as<LocalLimit>(pushdown->execute(make<LocalLimit>(five,u)))->child());
    check(IntegerLiteral::unapply(*as<LocalLimit>(pushed->children()[0])->limit_expr())==5 && as<LocalLimit>(pushed->children()[0])->child()==f.unknown && IntegerLiteral::unapply(*as<LocalLimit>(pushed->children()[1])->limit_expr())==2,"source Union pushdown/merge combination");
}
void failures() {
    Fixture f; auto options=f.options(); auto known=make<Source>(LogicalPlan::Attributes{f.a},1);
    auto pair=Limit::apply(literal(2),known);
    rejects([&]{make<EliminateLimits>()->apply(pair);},"constant evaluation");
    auto merge=make<LocalLimit>(literal(2),make<LocalLimit>(literal(3),f.unknown));
    rejects([&]{make<EliminateLimits>()->apply(merge);},"Least binding");
    options.bind_least=closure<EliminateLimitsOptions::LeastBinder>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const PlanningBorrow<const Least> &)->PlanningBorrow<const Least>{return {};});
    rejects([&]{make<EliminateLimits>(options)->apply(merge);},"valid native binding");
    options=f.options();options.bind_least=closure<EliminateLimitsOptions::LeastBinder>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const PlanningBorrow<const Least> &e){return e;});
    rejects([&]{make<EliminateLimits>(options)->apply(merge);},"valid native binding");
    options=f.options();options.evaluate=closure<ConstantEvaluator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &){return ConstantEvaluation::not_foldable();});
    rejects([&]{make<EliminateLimits>(options)->apply(pair);},"foldable evaluation");
    options=f.options();options.evaluate=closure<ConstantEvaluator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &){return ConstantEvaluation::failed(std::make_exception_ptr(std::runtime_error("native execution error")));});
    rejects([&]{make<EliminateLimits>(options)->apply(pair);},"native execution error");
    for(auto value:std::vector<duckdb::Value>{duckdb::Value(duckdb::LogicalType::INTEGER),duckdb::Value::BIGINT(2)}) {
        options=f.options();options.evaluate=closure<ConstantEvaluator>(std::tuple{qualify_native(value)},[](PlanningOwnerAccess &,const std::tuple<QualifiedNative<duckdb::Value>> &captures,const Expr &){return ConstantEvaluation::evaluated(std::get<0>(captures).get());});
        rejects([&]{make<EliminateLimits>(options)->apply(pair);},"non-NULL native INTEGER");
    }
    options=f.options();options.bind_least=closure<EliminateLimitsOptions::LeastBinder>(std::tuple{qualify_native(f.lease)},[](PlanningOwnerAccess &,const std::tuple<QualifiedNative<lemo::NativePlanningConnection>> &captures,const PlanningBorrow<const Least> &e){return lemo::bind_native_least(*std::get<0>(captures).get().get(),make<Least>(Expression::Children{e->children()[1],e->children()[0]}));});
    rejects([&]{make<EliminateLimits>(options)->apply(merge);},"original INTEGER Least");
    check(make<EliminateLimits>()->apply(f.unknown)==f.unknown,"missing services do not execute on irrelevant tree");
    rejects([&]{make<EliminateLimits>()->apply({});},"null plan");
    OptimizerSettings settings;
    {
        using Conf = lemo::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.EliminateLimits");
        Conf::with_existing_conf(excluded_conf, [&] {
            check(make<ExclusionFixture>(settings)->execute(merge)==merge,"actual optional exclusion retains original legal limit plan without invoking unavailable services");
        });
    }
    rejects([&]{make<FullDefaultFixture>()->execute(merge);},"default batches require query-owned OptimizerServices");

}
}
TEST(EliminateLimits, BoundsAndZero) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { bounds_and_zero(); });
}

TEST(EliminateLimits, Combinations) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { combinations(); });
}

TEST(EliminateLimits, Failures) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { failures(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
