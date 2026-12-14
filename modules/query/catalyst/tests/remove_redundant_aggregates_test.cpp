#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/remove_redundant_aggregates.hpp"
#include "lemo/catalyst/optimizer/remove_noop_operators.hpp"
#include "lemo/catalyst/optimizer/propagate_empty_relation.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/query_result.hpp>
#include <iostream>
namespace {
using namespace lemo::catalyst;namespace d=duckdb;
using Expr=Expression::Ptr;using LP=LogicalPlan::Ptr;using Named=PlanningBorrow<const NamedExpression>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *fragment){try{action();}catch(const std::exception&e){if(std::string(e.what()).find(fragment)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection: "+std::string(fragment));}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
auto attr(const char *name){return make<AttributeReference>(name,d::LogicalType::INTEGER);}
auto alias(Expr expression,const char *name){return make<Alias>(std::move(expression),name);}
Expr number(int n){return make<Literal>(d::Value::INTEGER(n));}
class Hint final:public AggregateHint{
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<Hint>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Hint(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateHint(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{AggregateHint::Trace(v);fields_.Trace(v);}
private:PlanningFields<>fields_;
};
// Negative planning classification only; not a native random implementation.
class Volatile final:public UnaryExpression{
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct NodeFactory<Volatile>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr p){return {capture_origin(),prepare_children(access,Children{p})};}
public:Volatile(PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)){}
    d::LogicalType data_type()const override{return child()->data_type();}bool nullable()const override{return true;}
    bool deterministic()const override{return false;}bool foldable()const override{return false;}
    std::string node_name()const override{return "VolatileFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:Ptr copy_with_children(Children c)const override{return make<Volatile>(c.at(0));}
    bool same_parameters(const Expression&)const override{return true;}size_t parameter_hash()const override{return 0;}
};
struct Fixture{
    d::DuckDB database{nullptr};d::Connection connection{database};
    AttributePtr a=attr("a"),b=attr("b");LP leaf=make<LocalRelation>(LogicalPlan::Attributes{a,b});
    lemo::CatalystExpressionCompiler compiler{connection,AttributeSeq({a,b})};
    auto aggregate(LogicalPlan::Expressions groups,Aggregate::AggregateList outputs,LP child){return make<Aggregate>(std::move(groups),std::move(outputs),std::move(child),make<Hint>());}
    auto count(Expr e,bool distinct=false){return lemo::bind_native_count(connection,e)->to_aggregate_expression(distinct);}
    auto maximum(Expr e){return lemo::bind_native_max(connection,e)->to_aggregate_expression();}
    auto lower(){return aggregate({a,b},{a,b},leaf);}
};
class SourceBatch final:public RuleExecutor<LogicalPlan>{
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<SourceBatch>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    SourceBatch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
private:PlanningFields<>fields_;
protected:std::string name()const override{return "SourceRemoveRedundantAggregates";}
    std::vector<Batch>batches()const override{return {{"RemoveRedundantAggregates",fixed_point(10),{
        make<RemoveRedundantAggregates>(),make<RemoveNoopOperators>()}}};}
};
class Configured final:public Optimizer{
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<Configured>;
    static GCArgs prepare(PlanningOwnerAccess &access,OptimizerSettings s={}){return {prepare_base(access,{},std::move(s))};}
public:Configured(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)){}
    std::vector<Batch>default_batches()const override{return {{"RemoveRedundantAggregates",fixed_point(10),{make<RemoveRedundantAggregates>()}}};}
};
class Unassembled final:public Optimizer{
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<Unassembled>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access,{})};}
public:Unassembled(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)){}
};
void source_contracts(){
    Fixture f;auto rule=make<RemoveRedundantAggregates>();
    auto unused=alias(f.count(f.b),"unused");auto lower=f.aggregate({f.a},{f.a,unused},f.leaf);
    auto upper=f.aggregate({f.a},{f.a},lower);
    TreeNodeTag<std::string>tag{"redundant-aggregate"};upper->set_tag_value(tag,std::string("upper"));
    auto result=cast<const Aggregate>(rule->apply(upper));
    auto projected=cast<const Project>(result->child());
    check(projected && projected->project_list().to_vector()==Project::ProjectList({f.a}) && projected->child()==f.leaf,"only referenced lower outputs projected, unused aggregate removed");
    check(result->aggregate_expressions()==upper->aggregate_expressions() && result->grouping_expressions()==upper->grouping_expressions() && result->hint()==upper->hint() &&
        result->get_tag_value(tag)==upper->get_tag_value(tag),"upper output/grouping/hint/tags retained");
    const auto lower_outputs=lower->aggregate_expressions();
    check(upper->child()==lower && lower_outputs[1]==unused,"original tree immutable");
    auto third=f.aggregate({f.a},{f.a},upper);auto collapsed=make<SourceBatch>()->execute(third);
    check(!collapsed->exists([&](const LP &p){return p==lower || p==upper;}),"source fixed point removes multiple redundant layers");
    auto sensitive=f.aggregate({f.a},{f.a,alias(f.count(f.b),"n")},f.lower());
    check(rule->apply(sensitive)==sensitive,"non-distinct native Count sensitive to duplicate input");
    auto max=f.maximum(f.b);auto count_distinct=f.count(f.b,true);
    auto agnostic=f.aggregate({f.a},{f.a,alias(max,"max"),alias(count_distinct,"distinct")},f.lower());
    check(cast<const Project>(cast<const Aggregate>(rule->apply(agnostic))->child())!=nullptr,
        "native duplicate-agnostic Max and explicit DISTINCT permit lower removal");
    auto reference=alias(f.count(f.b),"n");auto producing=f.aggregate({f.a},{f.a,reference},f.leaf);
    auto consumes=f.aggregate({reference->to_attribute()},{reference->to_attribute()},producing);
    check(rule->apply(consumes)==consumes,"cannot replace referenced lower aggregate result with per-row Project");
    auto addition=lemo::bind_native_binary_arithmetic(f.connection,make<Add>(f.a,f.b,EvalMode::Ansi));
    auto computed=alias(addition,"c");auto alias_lower=f.aggregate({addition},{computed,unused},f.leaf);
    auto alias_upper=f.aggregate({computed->to_attribute()},{computed->to_attribute()},alias_lower);
    auto alias_result=cast<const Aggregate>(rule->apply(alias_upper));
    check(cast<const Project>(alias_result->child())->project_list().to_vector()==Project::ProjectList({computed}),"computed deterministic nonaggregate output and alias identity retained");
    auto nondeterministic=alias(make<Volatile>(f.a),"v");
    auto nd_lower=f.aggregate({f.a},{f.a,nondeterministic},f.leaf);
    auto nd_upper=f.aggregate({f.a,nondeterministic->to_attribute()},{f.a,nondeterministic->to_attribute()},nd_lower);
    auto nd_result=cast<const Project>(rule->apply(nd_upper));
    check(nd_result && nd_result->child()==nd_lower,"distinct-key branch may remove upper but never bypass referenced nondeterministic lower result");
    auto nd_output=f.aggregate({f.a},{f.a,nondeterministic},f.lower());
    check(cast<const Project>(cast<const Aggregate>(rule->apply(nd_output))->child())!=nullptr,
        "source permits nondeterministic upper output when lower referenced values are deterministic");
    auto stale_arg=make<AttributeReference>("b",d::LogicalType::VARCHAR,true,Metadata{},f.b->expr_id());
    auto stale_fn=cast<const NativeAggregateFunction>(max->aggregate_function()->with_new_children({stale_arg}));
    check(stale_fn && !stale_fn->duplicate_agnostic(),"stale native binding cannot issue duplicate qualification");
    auto stale_upper=f.aggregate({f.a},{f.a,alias(stale_fn->to_aggregate_expression(),"m")},f.lower());
    check(rule->apply(stale_upper)==stale_upper,"unknown duplicate qualification keeps original aggregation");
    AliasProjectionOptions projection;projection.candidate_limit=3;projection.empty_to_null_ordering_compatible=true;
    auto with_options=cast<const Aggregate>(make<RemoveRedundantAggregates>(DistinctKeyOptions{},projection)->apply(f.aggregate({f.a},{f.a},f.lower())));
    auto p=cast<const Project>(with_options->child());
    check(p->projection_options().candidate_limit==3 && !p->projection_options().empty_to_null_ordering_compatible,
        "query projection snapshot retained while old native ordering proof is not transplanted");
    rejects([&]{rule->apply(LP{});},"null plan");
}
LP semi_key_plan(Fixture &f,bool anti,bool alias_key,bool drop_key=false){
    auto b=alias_key?Named(alias(f.b,"d")):Named(f.b);
    Aggregate::AggregateList outputs{f.a,b};if(drop_key)outputs={f.a,alias(Literal::true_literal(),"flag")};
    auto lower=f.aggregate({f.a,f.b},outputs,f.leaf);
    auto right=make<LocalRelation>(LogicalPlan::Attributes{attr("right")});
    JoinType::Ptr kind=anti?JoinType::Ptr(make<LeftAnti>()):JoinType::Ptr(make<LeftSemi>());
    return make<Join>(lower,right,kind);
}
void distinct_key_contracts(){
    Fixture f;auto rule=make<RemoveRedundantAggregates>();
    for(bool anti:{false,true})for(bool aliased:{false,true}){
        auto join=semi_key_plan(f,anti,aliased);auto fields=join->output();
        auto upper=f.aggregate({fields[0],fields[1]},{fields[0]},join);
        auto result=cast<const Project>(rule->apply(upper));
        check(result && result->child()==join && result->project_list().to_vector()==Project::ProjectList({fields[0]}),"semi/anti child key propagation permits grouping removal without losing parent projection");
        auto all=f.aggregate({fields[0],fields[1]},{fields[0],fields[1]},join);
        check(make<SourceBatch>()->execute(all)==join,"source no-op Project cleanup belongs to next rule");
    }
    auto join=semi_key_plan(f,false,false);auto fields=join->output();
    auto not_subset=f.aggregate({fields[0]},{fields[0]},join);
    check(rule->apply(not_subset)==not_subset,"child full distinct key is not subset of narrower grouping");
    auto dropped=semi_key_plan(f,false,false,true);auto output=dropped->output();
    auto no_key=f.aggregate({output[0],output[1]},{output[0],output[1]},dropped);
    check(dropped->distinct_keys({}).empty() && rule->apply(no_key)==no_key,"loss of an unprojected grouping key prevents uniqueness inference");
    auto make_plan=[&]{auto count=alias(f.count(f.b),"n");auto lower=f.aggregate({f.a},{f.a,count},f.leaf);
        return f.aggregate({f.a,count->to_attribute()},{f.a,count->to_attribute()},lower);};
    auto known=make_plan();check(cast<const Project>(rule->apply(known))!=nullptr,"child key subset may include extra grouped aggregate-result column");
    DistinctKeyOptions disabled;disabled.propagate_distinct_keys_enabled=false;
    auto fresh=make_plan();check(make<RemoveRedundantAggregates>(disabled)->apply(fresh)==fresh,"disabled key propagation tested on fresh lazy-key plan");
    auto plain=f.aggregate({f.a},{f.a},f.lower());
    {
        auto exclusion_conf = lemo::sql::internal::SQLConf::get()->clone();
        exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.RemoveRedundantAggregates");
        lemo::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
            check(make<Configured>()->execute(plain)->fast_equals(*plain),"real Optimizer exclusion");
        });
    }
    check(!make<Configured>()->execute(plain)->fast_equals(*plain),"real configured Optimizer consumer");
    rejects([&]{make<Unassembled>()->execute(plain);},"default batches require query-owned OptimizerServices");
}
d::unique_ptr<d::Expression> rebase(d::unique_ptr<d::Expression> expression,const d::vector<d::ColumnBinding>&bindings){
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression,[&](auto &r,auto &node){
        check(r.Index()<bindings.size(),"native fixture slot bounds");node=d::make_uniq<d::BoundColumnRefExpression>(r.GetReturnType(),bindings[r.Index()]);});return expression;
}
d::unique_ptr<d::LogicalOperator> compile(Fixture &f,const LP &plan,const std::string &sql,uint64_t &index){
    if(plan==f.leaf){auto statements=f.connection.ExtractStatements(sql);d::unique_ptr<d::LogicalOperator> input;
        f.connection.context->RunFunctionInTransaction([&]{d::Planner planner(*f.connection.context);planner.CreatePlan(std::move(statements[0]));input=std::move(planner.plan);});return input;}
    if(auto project=cast<const Project>(plan)){
        auto child=compile(f,project->child(),sql,index);child->ResolveOperatorTypes();
        lemo::CatalystExpressionCompiler compiler(f.connection,AttributeSeq(project->child()->output()));
        d::vector<d::unique_ptr<d::Expression>> values;auto bindings=child->GetColumnBindings();
        for(const auto &value:project->project_list())values.push_back(rebase(compiler.compile(value),bindings));
        auto result=d::make_uniq<d::LogicalProjection>(d::TableIndex(index++),std::move(values));result->children.push_back(std::move(child));return result;
    }
    auto aggregate=cast<const Aggregate>(plan);check(bool(aggregate),"native fixture only handles genuine leaf/Project/Aggregate");
    auto child=compile(f,aggregate->child(),sql,index);
    lemo::execution::aggregate::AggregateExecRequest request;request.child=make<lemo::execution::PlanLater>(aggregate->child());
    for(const auto &group:aggregate->grouping_expressions())request.grouping_expressions.push_back(cast<const NamedExpression>(group));
    for(const auto &output:aggregate->aggregate_expressions()){
        auto rewritten=output->transform([&](const Expr &node)->std::optional<Expr>{if(auto call=cast<const AggregateExpression>(node)){
            request.aggregate_expressions.push_back(call);request.aggregate_attributes.push_back(call->result_attribute());return call->result_attribute();}return {};});
        request.result_expressions.push_back(cast<const NamedExpression>(rewritten));
    }
    auto groups=d::TableIndex(index++),calls=d::TableIndex(index++),evaluated=d::TableIndex(index++),results=d::TableIndex(index++);
    return lemo::compile_native_aggregate_phase(f.connection,request,std::move(child),{groups,calls,evaluated,results},lemo::NativeAggregateDistinctInput::NoDistinct);
}
std::vector<std::string> rows(d::QueryResult &result){
    result.Complete();if(result.HasError())result.ThrowError();std::vector<std::string> output;
    for(d::idx_t row=0;row<result.RowCount();++row){std::string line;for(size_t col=0;col<result.GetTypes().size();++col)line+=result.Collection().GetValue(col,row).ToString()+"|";output.push_back(line);}std::sort(output.begin(),output.end());return output;
}
std::vector<std::string> execute(Fixture &f,const LP &plan,const std::string &sql){uint64_t index=1000;auto root=compile(f,plan,sql,index);root->ResolveOperatorTypes();auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));return rows(*result);}
void native_compositions(){
    Fixture f;auto rule=make<RemoveRedundantAggregates>();
    auto lower=f.aggregate({f.a,f.b},{f.a,f.b},f.leaf);
    auto upper=f.aggregate({f.a},{f.a,alias(f.maximum(f.b),"m")},lower);
    auto sensitive=f.aggregate({f.a},{f.a,alias(f.count(f.b),"n")},lower);
    auto count=alias(f.count(f.b),"n");auto counts=f.aggregate({f.a},{f.a,count},f.leaf);
    auto keys=f.aggregate({f.a,count->to_attribute()},{f.a,count->to_attribute()},counts);
    auto one=alias(number(1),"one");auto global=f.aggregate({},{one},f.leaf);
    auto guarded=f.aggregate({one->to_attribute()},{alias(f.maximum(one->to_attribute()),"m")},global);
    check(rule->apply(guarded)==guarded,"SPARK-53155 lower global retained independently of duplicate-agnostic upper");
    auto empty_first=make<PropagateEmptyRelation>();
    check(rule->apply(empty_first->apply(guarded))->fast_equals(*guarded),"source PropagateEmptyRelation then rule retains the global-lower shape");
    const std::string populated="SELECT * FROM (VALUES (1::INTEGER,2::INTEGER),(1,2),(1,NULL),(2,3),(NULL,4),(NULL,4)) t(a,b)";
    const std::string empty="SELECT NULL::INTEGER a,NULL::INTEGER b WHERE FALSE";
    for(const auto &sql:{populated,empty})for(const auto &plan:std::vector<LP>{upper,sensitive,keys,guarded}){
        auto before=execute(f,plan,sql),after=execute(f,rule->apply(plan),sql);
        std::vector<std::string> expected;
        if (plan == guarded) expected = {"1|"};
        else if (sql == populated) {
            if (plan == upper) expected = {"1|2|", "2|3|", "NULL|4|"};
            else if (plan == sensitive) expected = {"1|1|", "2|1|", "NULL|1|"};
            else expected = {"1|2|", "2|1|", "NULL|2|"};
        }
        check(before == expected && after == expected,
            "both composed aggregate paths match independent complete populated/empty bags");
    }
}
}

TEST(CatalystRemoveRedundantAggregates, SourceContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        source_contracts();
    });
}

TEST(CatalystRemoveRedundantAggregates, DistinctKeyContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        distinct_key_contracts();
    });
}

TEST(CatalystRemoveRedundantAggregates, NativeCompositions) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        native_compositions();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
