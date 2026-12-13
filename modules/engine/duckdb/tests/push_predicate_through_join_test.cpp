#include "gtest_runner.hpp"
#include <duckdb/planner/binder.hpp>
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_join.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/optimizer/combine_filters.hpp"
#include "lemo/catalyst/optimizer/reorder_join.hpp"
#include "lemo/catalyst/optimizer/cost_based_join_reorder.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include "native_join_region_fixture.hpp"
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <algorithm>
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using Plan=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected predicate-pushdown failure");}
Expr all(const c::Expression::Children &conditions){check(!conditions.empty(),"fixture nonempty conjunction");auto result=conditions.front();for(size_t i=1;i<conditions.size();++i)result=planning_node<c::And>(result,conditions[i]);return result;}
auto filter(Expr condition,Plan child){return planning_node<c::Filter>(std::move(condition),std::move(child));}
auto join(Plan left,Plan right,c::JoinType::Ptr type,std::optional<Expr> condition={},c::JoinHint hint=c::JoinHint::NONE){return planning_node<c::Join>(std::move(left),std::move(right),std::move(type),std::move(condition),std::move(hint));}
struct Fixture{
    d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    e::PlanningBorrow<const c::AttributeReference> a=planning_node<c::AttributeReference>("left_key",d::LogicalType::INTEGER),
        lv=planning_node<c::AttributeReference>("left_value",d::LogicalType::INTEGER),
        b=planning_node<c::AttributeReference>("right_key",d::LogicalType::INTEGER),
        rv=planning_node<c::AttributeReference>("right_value",d::LogicalType::INTEGER),
        mark=planning_node<c::AttributeReference>("matched",d::LogicalType::BOOLEAN,false);
    e::PlanningBorrow<const c::LocalRelation> left=planning_node<c::LocalRelation>(Attrs{a,lv}),right=planning_node<c::LocalRelation>(Attrs{b,rv});
    c::JoinHint hint{{},c::HintInfo{c::SHUFFLE_HASH}};
    Expr compare(Expr x,Expr y,bool equality=false){e::PlanningBorrow<const c::BinaryComparison> expression=equality?e::PlanningBorrow<const c::BinaryComparison>(planning_node<c::EqualTo>(x,y)):e::PlanningBorrow<const c::BinaryComparison>(planning_node<c::GreaterThan>(x,y));return compiler.bind_comparison(expression);}
    Expr on(){return compare(a,b,true);}Expr l(){return compare(lv,planning_node<c::Literal>(d::Value::INTEGER(0)));}
    Expr r(){return compare(rv,planning_node<c::Literal>(d::Value::INTEGER(0)));}Expr both(){return compare(lv,rv);}
    std::vector<c::JoinType::Ptr> types(){return {planning_node<c::Inner>(),planning_node<c::Cross>(),planning_node<c::LeftOuter>(),planning_node<c::RightOuter>(),planning_node<c::LeftSemi>(),planning_node<c::LeftAnti>(),planning_node<c::ExistenceJoin>(mark),planning_node<c::LeftSingle>(),planning_node<c::FullOuter>()};}
};
void direction_matrix(Fixture &f){
    auto rule=planning_node<c::PushPredicateThroughJoin>();
    Expr l=f.l(),r=f.r(),both=f.both(),on=f.on(),t=c::Literal::true_literal();
    check(l->deterministic()&&!l->throwable()&&r->deterministic()&&!r->throwable(),"native integer comparison facts must qualify single-side pushdown");
    for(const auto &type:f.types()){
        auto original_join=join(f.left,f.right,type,on,f.hint);
        auto original_where=filter(all({l,r,both,t}),original_join);
        auto local=rule->apply_locally(original_where);
        if(dynamic_cast<const c::FullOuter *>((&*type))){check(!local&&rule->apply(original_where)==original_where,"FullOuter is not a push-through type");continue;}
        Plan expected;
        if(dynamic_cast<const c::InnerLike *>((&*type)))expected=join(filter(all({l,t}),f.left),filter(r,f.right),type,all({both,on}),f.hint);
        else if(dynamic_cast<const c::RightOuter *>((&*type)))expected=filter(all({l,t,both}),join(f.left,filter(r,f.right),type,on,f.hint));
        else expected=filter(all({r,both}),join(filter(all({l,t}),f.left),f.right,type,on,f.hint));
        check(local&&(*local)->fast_equals(*expected),"WHERE direction/order/hint matrix differs from fixed source");
        // Matrix deliberately includes right references above semi/anti to
        // exercise the helper partition contract, not claim Analyzer validity.
        auto original_on=join(f.left,f.right,type,all({on,l,r,both,t}),f.hint);
        auto pushed_on=rule->apply_locally(original_on);
        if(dynamic_cast<const c::LeftSingle *>((&*type))){check(pushed_on&&*pushed_on==original_on,"LeftSingle ON preserves original node");continue;}
        if(dynamic_cast<const c::InnerLike *>((&*type))||dynamic_cast<const c::LeftSemi *>((&*type)))expected=join(filter(all({l,t}),f.left),filter(r,f.right),type,all({on,both}),f.hint);
        else if(dynamic_cast<const c::RightOuter *>((&*type)))expected=join(filter(all({l,t}),f.left),f.right,type,all({r,on,both}),f.hint);
        else expected=join(f.left,filter(r,f.right),type,all({l,t,on,both}),f.hint);
        check(pushed_on&&(*pushed_on)->fast_equals(*expected),"ON direction/order/hint matrix differs from fixed source");
    }
    auto full=join(f.left,f.right,planning_node<c::FullOuter>(),on,f.hint);
    check(!rule->apply_locally(full),"FullOuter ON has no local match");
    auto old_on=all({on,both});auto condition=f.compare(f.a,f.rv);
    auto original=filter(condition,join(f.left,f.right,planning_node<c::Inner>(),old_on,f.hint));
    auto result=rule->apply_locally(original);
    auto expected=join(f.left,f.right,planning_node<c::Inner>(),all({condition,old_on}),f.hint);
    check(result&&(*result)->fast_equals(*expected),"new WHERE common terms precede original ON as one unsplit expression");
    auto repeated=filter(all({l,l}),join(f.left,f.right,planning_node<c::Inner>(),on));
    check(dynamic_cast<const c::Join *>((&**rule->apply_locally(repeated)))->left()->fast_equals(*filter(all({l,l}),f.left)),"pushdown preserves repeated predicates; it does not introduce set deduplication");
}
class Events final:public e::PlanningHeapObject {
    struct GCArgs{std::tuple<std::vector<std::string>> fields;};friend struct c::NodeFactory<Events>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {{std::vector<std::string>{}}};}
public:
    Events(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    std::vector<std::string> &values()const{return fields_.get<0>();}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<std::vector<std::string>> fields_;
};
class Facts final:public c::UnaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<bool,bool,cppgc::Member<const Events>,std::string,bool,bool> fields;};
    friend struct c::NodeFactory<Facts>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Expr child,bool deterministic,bool throwable,e::PlanningBorrow<const Events> events={},std::string name="probe",bool fail_deterministic=false,bool fail_throwable=false){
        return {capture_origin(),prepare_children(access,{child}),{deterministic,throwable,access.member(events),std::move(name),fail_deterministic,fail_throwable}};
    }
    void event(const std::string &suffix)const{if(auto events=c::CurrentAccess::get().local(fields_.get<2>()))events->values().push_back(fields_.get<3>()+suffix);}
public:
    Facts(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    bool deterministic()const override{event(".det");if(fields_.get<4>())throw std::runtime_error(fields_.get<3>()+" determinism failed");return fields_.get<0>();}
    bool throwable()const override{event(".throw");if(fields_.get<5>())throw std::runtime_error(fields_.get<3>()+" throwable failed");return fields_.get<1>();}
    c::AttributeSet references()const override{event(".refs");return child()->references();}
    d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    std::string node_name()const override{return "PushdownFactsFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{UnaryExpression::Trace(visitor);fields_.Trace(visitor);}
protected:
    Ptr copy_with_children(Children children)const override{return planning_node<Facts>(children.at(0),fields_.get<0>(),fields_.get<1>(),c::CurrentAccess::get().local(fields_.get<2>()),fields_.get<3>(),fields_.get<4>(),fields_.get<5>());}
    bool same_parameters(const c::Expression &other)const override{return this==&other;}size_t parameter_hash()const override{return 0;}
private:c::PlanningFields<bool,bool,cppgc::Member<const Events>,std::string,bool,bool> fields_;
};
void facts_and_subqueries(Fixture &f){
    auto rule=planning_node<c::PushPredicateThroughJoin>();
    auto on=f.on(),l=f.l(),r=f.r(),both=f.both();
    auto text=planning_node<c::AttributeReference>("cast_text",d::LogicalType::VARCHAR);
    auto cast=f.compiler.bind_cast(planning_node<c::Cast>(text,d::LogicalType::INTEGER));
    auto throwable=f.compare(cast,planning_node<c::Literal>(d::Value::INTEGER(0)));
    check(throwable->deterministic()&&throwable->throwable(),"real VARCHAR->INTEGER cast separates deterministic and throwable facts");
    auto text_left=planning_node<c::LocalRelation>(Attrs{f.a,f.lv,text});
    auto original=filter(all({throwable,both,l,r}),join(text_left,f.right,planning_node<c::Inner>(),on,f.hint));
    auto expected=filter(throwable,join(filter(l,text_left),filter(r,f.right),planning_node<c::Inner>(),all({both,on}),f.hint));
    check((*rule->apply_locally(original))->fast_equals(*expected),"deterministic throwable stays above join while safe terms move");
    auto unstable=planning_node<Facts>(f.a,false,false);
    auto mixed=filter(all({unstable,throwable,both}),join(text_left,f.right,planning_node<c::Inner>(),on));
    auto mixed_result=rule->apply_locally(mixed);
    auto residual=dynamic_cast<const c::Filter *>((&**mixed_result));
    check(residual&&residual->condition()->fast_equals(*all({unstable,throwable})),"common safe terms are separated before stayUp, preserving stayUp order");
    auto exists=planning_node<c::Exists>(f.right,c::Expression::Children{f.a});
    check(exists->deterministic()&&!exists->throwable(),"correlated Exists metadata qualifies as a single-side predicate");
    auto side=rule->apply_locally(filter(exists,join(f.left,f.right,planning_node<c::Inner>(),on)));
    check(side&&(*side)->fast_equals(*join(filter(exists,f.left),f.right,planning_node<c::Inner>(),on)),"single-side Exists may push into side Filter without canEvaluateWithinJoin");
    auto or_subquery=planning_node<c::Or>(exists,both);
    auto common=rule->apply_locally(filter(all({or_subquery,on}),join(f.left,f.right,planning_node<c::Inner>())));
    check(common&&(*common)->fast_equals(*filter(or_subquery,join(f.left,f.right,planning_node<c::Inner>(),on))),"cross-side predicate containing Exists stays Filter; ordinary comparison enters ON");
    auto event_state=planning_node<Events>();auto &events=event_state->values();
    auto probe=planning_node<Facts>(f.a,true,false,event_state,"single");
    auto single=join(f.left,f.right,planning_node<c::LeftSingle>(),probe);
    check(*rule->apply_locally(single)==single&&!events.empty()&&events.front()=="single.det","LeftSingle ON still evaluates split metadata before returning original");
    auto fail=planning_node<Facts>(f.a,true,false,e::PlanningBorrow<const Events>{},"failure",true);
    rejects([&]{rule->apply_locally(join(f.left,f.right,planning_node<c::LeftSingle>(),fail));},"determinism failed");
    auto full=join(f.left,f.right,planning_node<c::FullOuter>(),fail);
    check(!rule->apply_locally(full)&&!rule->apply_locally(filter(fail,full)),"unsupported join types do not inspect condition facts");
    events.clear();auto first=planning_node<Facts>(f.a,true,false,event_state,"first"),second=planning_node<Facts>(f.b,true,false,event_state,"second",true);
    rejects([&]{rule->apply_locally(join(f.left,f.right,planning_node<c::Inner>(),all({first,second})));},"second determinism failed");
    check(events==std::vector<std::string>({"first.det","first.throw","second.det"}),"finish first metadata partition before any side-reference inspection");
    events.clear();auto nondet=planning_node<Facts>(f.a,false,false,event_state,"nondet",false,true);
    check(rule->apply_locally(filter(nondet,join(f.left,f.right,planning_node<c::Inner>(),on))).has_value(),"non-determinism short circuits throwable reads");
    check(events==std::vector<std::string>({"nondet.det","nondet.det"}),"source early guards do not call throwable on rejected non-deterministic condition");
}
class Input final:public e::LeafExecNode {
    using Stored=c::FieldCodec<Attrs>::Stored;
    struct GCArgs{GCBase base;std::tuple<Stored> fields;};friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Attrs output){return {{capture_origin(),prepare_children(access,{})},{c::FieldCodec<Attrs>::store(access,std::move(output))}};}
public:
    Input(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExecNode(access,std::move(args.base)),fields_(std::move(args.fields)){}
    Attributes output()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{LeafExecNode::Trace(visitor);fields_.Trace(visitor);}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return planning_node<Input>(output());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output()==static_cast<const Input&>(other).output();}
    size_t parameter_hash()const override{return output().size();}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:c::PlanningFields<Stored> fields_;
};
class Inputs final:public e::SparkStrategy {
public:using Bindings=std::vector<std::pair<Plan,e::SparkPlan::Ptr>>;
private:
    using Stored=c::FieldCodec<Bindings>::Stored;
    struct GCArgs{std::tuple<Stored> fields;};friend struct c::NodeFactory<Inputs>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Bindings values){return {{c::FieldCodec<Bindings>::store(access,std::move(values))}};}
public:
    Inputs(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    Candidates apply(const Plan &logical)const override{auto access=c::CurrentAccess::get();for(const auto &binding:c::FieldRead<Stored>::read(access,fields_.get<0>()))if(binding.first==logical)return {binding.second};return {};}
    void Trace(cppgc::Visitor *visitor)const override{SparkStrategy::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<Stored> fields_;
};
class Planner final:public e::SparkPlanner {
    using Stored=c::FieldCodec<std::vector<StrategyPtr>>::Stored;
    struct GCArgs{std::tuple<Stored> fields;};friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,std::vector<StrategyPtr> values){return {{c::FieldCodec<std::vector<StrategyPtr>>::store(access,std::move(values))}};}
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    std::vector<StrategyPtr> strategies()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<Stored> fields_;
};
class Handler final:public c::HintErrorHandler {
    struct GCArgs{};friend struct c::NodeFactory<Handler>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    Handler(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:HintErrorHandler(access){}
    void hint_not_recognized(const std::string &,const std::vector<Expr> &)const override{throw std::logic_error("unexpected hint");}
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &)const override{throw std::logic_error("unexpected hint relation");}
    void join_not_found_for_join_hint(const c::HintInfo &)const override{throw std::logic_error("missing hinted join");}
    void join_hint_not_supported(const c::HintInfo &,const std::string &)const override{throw std::logic_error("unsupported join hint");}
    void hint_overridden(const c::HintInfo &)const override{throw std::logic_error("overridden hint");}
};
class Backend final:public e::SparkPlannerBackend {
    struct GCArgs{std::tuple<cppgc::Member<const c::HintErrorHandler>> fields;};friend struct c::NodeFactory<Backend>;
    static GCArgs prepare(e::PlanningOwnerAccess &access){return {{access.member(planning_node<Handler>())}};}
public:
    Backend(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlannerBackend(access),fields_(std::move(args.fields)){}
    e::SparkPlan::Ptr make_aggregate(e::aggregate::AggregateExecRequest)const override{throw std::logic_error("no aggregate in pushdown fixture");}
    Expr normalize_key(const Expr &)const override{throw std::logic_error("no key normalization in pushdown fixture");}
    e::PlanningBorrow<const c::Literal> default_literal(const Expr &key)const override{check(key->data_type()==d::LogicalType::INTEGER,"native fixture integer key");return planning_node<c::Literal>(d::Value::INTEGER(0));}
    bool hash_key_supported(const Expr &key)const override{return key->data_type()==d::LogicalType::INTEGER;}
    bool orderable_keys(const c::Expression::Children &keys)const override{return std::all_of(keys.begin(),keys.end(),[](const Expr &key){return key->data_type()==d::LogicalType::INTEGER;});}
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler()const override{return c::CurrentAccess::get().local(fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlannerBackend::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<cppgc::Member<const c::HintErrorHandler>> fields_;
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const lemo::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}
std::vector<std::string> execute_task(Fixture &f,const Plan &logical,const Plan &left,const Plan &right,const Rows &lrows,const Rows &rrows){
    auto pl=planning_node<Input>(left->output()),pr=planning_node<Input>(right->output());
    auto inputs=planning_node<Inputs>(Inputs::Bindings{{left,pl},{right,pr}});
    e::JoinSelectionConfig config;config.join_selection.auto_broadcast_join_threshold=-1;
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{planning_node<e::JoinSelection>(config,planning_node<Backend>()),inputs,planning_node<e::BasicOperators>()});
    auto physical=planner->plan(logical).next();
    auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(physical);
    int left_builds=0,right_builds=0;
    auto binder = d::Binder::CreateBinder(*f.connection.context);
    lemo::NativeTaskRegionOptions options;
    options.binder = binder.get();
    options.allocate_index = [&] { return binder->GenerateTableIndex(); };
    lemo::NativeTaskInputBinding l{pl,[&](d::Connection &,const auto &allocate){++left_builds;return native_values(left->output(),lrows,allocate);}};
    lemo::NativeTaskInputBinding r{pr,[&](d::Connection &,const auto &allocate){++right_builds;return native_values(right->output(),rrows,allocate);}};
    auto native=lemo::test::native_rdd::compile_join_fixture(f.connection,prepared,l,r,options);native->ResolveOperatorTypes();
    check(left_builds==1&&right_builds==1,"one closed Task tree builds each source once, without intermediate materialization");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    std::vector<std::string> bag;
    for(size_t row=0;row<result->RowCount();++row){std::string value;for(size_t column=0;column<result->ColumnCount();++column){if(column)value+='|';auto v=result->Collection().GetValue(column,row);value+=v.IsNull()?"NULL":v.ToString();}bag.push_back(std::move(value));}
    std::sort(bag.begin(),bag.end());return bag;
}
void native_equivalence(Fixture &f){
    const d::Value null(d::LogicalType::INTEGER);
    Rows left{{1,10},{1,-5},{2,30},{3,40},{null,50},{4,null}},right{{1,15},{2,-1},{2,25},{5,50},{null,10}};
    auto rule=planning_node<c::PushPredicateThroughJoin>();
    int checks=0;
    for(const auto &type:f.types()){
        Rows rrows=right;if(dynamic_cast<const c::LeftSingle *>((&*type)))rrows={{1,15},{2,25},{5,50},{null,10}};
        auto on=f.on();
        auto base=join(f.left,f.right,type,on,f.hint);
        c::Expression::Children where{f.l()};
        if(!c::LeftExistence::unapply(type))where.push_back(f.r());
        if(dynamic_cast<const c::ExistenceJoin *>((&*type)))where.push_back(planning_node<c::Not>(f.mark));
        for(const auto &condition:std::vector<Expr>{all(where),c::Literal::false_literal(),planning_node<c::Literal>(d::Value(d::LogicalType::BOOLEAN))}){
            auto original=filter(condition,base);auto optimized=rule->apply(original);
            check(execute_task(f,original,f.left,f.right,left,rrows)==execute_task(f,optimized,f.left,f.right,left,rrows),"WHERE pushdown changed native result bag for join type");++checks;
        }
        for(const auto &condition:std::vector<Expr>{all({on,f.l(),f.r()}),all({on,c::Literal::false_literal()}),all({on,planning_node<c::Literal>(d::Value(d::LogicalType::BOOLEAN))})}){
            auto original=join(f.left,f.right,type,condition,f.hint);auto optimized=rule->apply(original);
            check(execute_task(f,original,f.left,f.right,left,rrows)==execute_task(f,optimized,f.left,f.right,left,rrows),"ON pushdown changed native result bag for join type");++checks;
        }
        // Empty inputs exercise unmatched-row and existence behavior.
        for(bool empty_left:{false,true}){
            Rows lrows=empty_left?Rows{}:left;Rows right_rows=empty_left?rrows:Rows{};
            auto original=join(f.left,f.right,type,all({on,f.l(),f.r()}),f.hint);
            check(execute_task(f,original,f.left,f.right,lrows,right_rows)==execute_task(f,rule->apply(original),f.left,f.right,lrows,right_rows),"empty-side native pushdown behavior differs");++checks;
        }
    }
    check(checks==72,"native matrix scenario count changed");
    auto text=planning_node<c::AttributeReference>("raw",d::LogicalType::VARCHAR);
    auto lrel=planning_node<c::LocalRelation>(Attrs{f.a,text});
    auto cast=f.compiler.bind_cast(planning_node<c::Cast>(text,d::LogicalType::INTEGER));
    auto predicate=f.compare(cast,planning_node<c::Literal>(d::Value::INTEGER(0)));
    auto original=filter(predicate,join(lrel,f.right,planning_node<c::Inner>(),f.on(),f.hint));
    auto optimized=rule->apply(original);
    check(dynamic_cast<const c::Filter *>((&*optimized)),"throwable real cast remains above native Join");
    Rows valid{{1,d::Value("10")},{2,d::Value("-2")}};
    check(execute_task(f,original,lrel,f.right,valid,right)==execute_task(f,optimized,lrel,f.right,valid,right),"deterministic throwable predicate changed valid-data native output");
    Rows invalid{{1,d::Value("bad")}};
    rejects([&]{execute_task(f,original,lrel,f.right,invalid,right);},"Could not convert");
    rejects([&]{execute_task(f,optimized,lrel,f.right,invalid,right);},"Could not convert");
}
class StatsSource final:public c::LeafNode {
    using StoredOutput=c::FieldCodec<Attributes>::Stored;using StoredStats=c::FieldCodec<c::Statistics>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<StoredOutput,StoredStats> fields;};friend struct c::NodeFactory<StatsSource>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Attributes output,c::Statistics stats){return {capture_origin(),prepare_children(access,{}),{c::FieldCodec<Attributes>::store(access,std::move(output)),c::FieldCodec<c::Statistics>::store(access,std::move(stats))}};}
public:
    StatsSource(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    Attributes output()const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredOutput>::read(access,fields_.get<0>());}
    c::Statistics stats(const c::StatisticsOptions &)const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredStats>::read(access,fields_.get<1>());}
    std::string node_name()const override{return "PushdownBatchStats";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{LeafNode::Trace(visitor);fields_.Trace(visitor);}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children)const override{return planning_node<StatsSource>(output(),stats({}));}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    bool same_parameters(const c::LogicalPlan &other)const override{return this==&other;}size_t parameter_hash()const override{return 0;}
private:c::PlanningFields<StoredOutput,StoredStats> fields_;
};
class JoinBatches final:public c::RuleExecutor<c::LogicalPlan> {
    using Stored=c::FieldCodec<c::CostBasedJoinReorderOptions>::Stored;
    struct GCArgs{std::tuple<Stored> fields;};friend struct c::NodeFactory<JoinBatches>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,c::CostBasedJoinReorderOptions options){return {{c::FieldCodec<c::CostBasedJoinReorderOptions>::store(access,std::move(options))}};}
public:
    JoinBatches(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name()const override{return "JoinPreparationBatchFixture";}
    std::vector<Batch> batches()const override{
        auto access=c::CurrentAccess::get();auto options=c::FieldRead<Stored>::read(access,fields_.get<0>());
        return {{"Operator Optimizations",fixed_point(100),{planning_node<c::CombineFilters>(),planning_node<c::ReorderJoin>(),planning_node<c::PushPredicateThroughJoin>()}},{"Join Reorder",fixed_point(1),{planning_node<c::CostBasedJoinReorder>(options)}}};
    }
private:c::PlanningFields<Stored> fields_;
};
void batch_handoff(Fixture &f){
    auto z=planning_node<c::AttributeReference>("third",d::LogicalType::INTEGER);
    auto column=[](int count){c::ColumnStat s;s.distinct_count=count;s.null_count=0;s.min=d::Value::INTEGER(1);s.max=d::Value::INTEGER(count);s.avg_len=s.max_len=4;return s;};
    auto t1=planning_node<StatsSource>(Attrs{f.a,f.lv},c::Statistics(16000,c::BigInt(1000),c::AttributeMap<c::ColumnStat>({{f.a,column(2)},{f.lv,column(10)}}))),
        t2=planning_node<StatsSource>(Attrs{f.b},c::Statistics(240,c::BigInt(20),c::AttributeMap<c::ColumnStat>({{f.b,column(5)}}))),
        t3=planning_node<StatsSource>(Attrs{z},c::Statistics(1200,c::BigInt(100),c::AttributeMap<c::ColumnStat>({{z,column(100)}})));
    auto c12=f.on(),c13=f.compare(f.lv,z,true),local=f.compare(f.lv,planning_node<c::Literal>(d::Value::INTEGER(5)));
    auto original=filter(all({c12,c13,local}),join(join(t1,t2,planning_node<c::Inner>()),t3,planning_node<c::Inner>()));
    c::CostBasedJoinReorderOptions options;options.join_reorder_enabled=true;options.star_schema.statistics.cbo_enabled=true;
    auto tracker=planning_node<c::QueryPlanningTracker>();
    auto result=planning_node<JoinBatches>(options)->execute_and_track(original,*tracker);
    auto filtered=filter(local,t1);
    auto reordered=join(join(filtered,t3,planning_node<c::Inner>(),c13),t2,planning_node<c::Inner>(),c12);
    const auto output=original->output();auto expected=planning_node<c::Project>(c::Project::ProjectList(output.begin(),output.end()),reordered);
    check(result->fast_equals(*expected),"real RuleExecutor batches pass side Filters from ReorderJoin/PushPredicateThroughJoin into CBO search");
    const auto *projection=dynamic_cast<const c::Project *>((&*result));const auto *root=dynamic_cast<const c::Join *>((&*projection->child()));
    const auto *lower=dynamic_cast<const c::Join *>((&*root->left()));
    // Pinned FilterEstimation uses (max-literal)/(max-min), not a discrete
    // count of integer values: ceil(1000 * (10-5)/(10-1)) = 556.
    check(lower->left()->stats(options.star_schema.statistics).row_count==556,"FilterEstimation supplies source-estimated reduced item rows to CBO");
    const auto summaries=tracker->rules();
    check(summaries.at("org.apache.spark.sql.catalyst.optimizer.PushPredicateThroughJoin").num_effective_invocations>0&&
        summaries.at("org.apache.spark.sql.catalyst.optimizer.CostBasedJoinReorder").num_effective_invocations>0,"tracker confirms both rule consumers actually changed the batch plan");
}

}

TEST(CatalystPushPredicateJoin, DirectionMatrix) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        direction_matrix(f);
    });
}

TEST(CatalystPushPredicateJoin, FactsAndSubqueries) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        facts_and_subqueries(f);
    });
}

TEST(CatalystPushPredicateJoin, NativeEquivalence) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_equivalence(f);
    });
}

TEST(CatalystPushPredicateJoin, BatchHandoff) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        batch_handoff(f);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
