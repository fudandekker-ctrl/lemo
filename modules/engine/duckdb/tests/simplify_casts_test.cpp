#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/optimizer/simplify_casts.hpp"
#include "lemo/catalyst/optimizer/unwrap_cast_in_binary_comparison.hpp"
#include <duckdb/function/cast/cast_function_set.hpp>
#include <limits>
#include <tuple>
#include <duckdb/common/error_data.hpp>
#include "lemo/catalyst/optimizer/null_propagation.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/optimizer/optimize_in.hpp"
#include "lemo/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/objects/assert_not_null.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <algorithm>
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected NullPropagation rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}Expr null(){return literal(d::Value(d::LogicalType::INTEGER));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
Expr value(Plan plan){return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture {
    d::DuckDB database{nullptr};lemo::NativePlanningConnection owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));d::Connection &connection=*owner.get();lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    e::PlanningBorrow<const c::AttributeReference>a=attr("a"),b=attr("b",false);Plan leaf=planning_node<c::LocalRelation>(Attrs{a,b});
};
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
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const lemo::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

std::vector<std::string> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(Inputs::Bindings{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}


e::PlanningBorrow<const c::Cast> cast(Fixture &f,Expr child,d::LogicalType type,c::CastMode mode=c::CastMode::Native,c::TypeAnnotationsPtr annotations={}){
    return f.compiler.bind_cast(planning_node<c::Cast>(std::move(child),std::move(type),mode,std::nullopt,std::move(annotations)));
}
using NativeCapture=c::QualifiedNative<lemo::NativePlanningConnection>;
auto compiler_for(const NativeCapture &capture){return lemo::CatalystExpressionCompiler(*capture.get().get(),c::AttributeSeq({}));}
c::SimplifyCasts::Bindings bindings(Fixture &f){auto access=c::CurrentAccess::get();c::SimplifyCasts::Bindings result;
    result.is_safe_numeric_widening=decltype(result.is_safe_numeric_widening)::make(access,c::qualify_native(f.owner),[](e::PlanningOwnerAccess &,const NativeCapture &capture,const d::LogicalType &source,const d::LogicalType &target)->bool{return compiler_for(capture).is_safe_numeric_widening(source,target);});
    result.bind_cast=decltype(result.bind_cast)::make(access,c::qualify_native(f.owner),[](e::PlanningOwnerAccess &,const NativeCapture &capture,const e::PlanningBorrow<const c::Cast> &node)->e::PlanningBorrow<const c::Cast>{return compiler_for(capture).bind_cast(node);});return result;
}
auto rule(Fixture &f){return planning_node<c::SimplifyCasts>(bindings(f));}
class Executor final:public c::RuleExecutor<c::LogicalPlan> {
    using Safe=c::FieldCodec<decltype(c::SimplifyCasts::Bindings::is_safe_numeric_widening)>::Stored;
    using Bind=c::FieldCodec<decltype(c::SimplifyCasts::Bindings::bind_cast)>::Stored;
    struct GCArgs{std::tuple<Safe,Bind> fields;};friend struct c::NodeFactory<Executor>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Fixture &fixture){auto values=bindings(fixture);return {{c::FieldCodec<decltype(values.is_safe_numeric_widening)>::store(access,values.is_safe_numeric_widening),c::FieldCodec<decltype(values.bind_cast)>::store(access,values.bind_cast)}};}
public:
    Executor(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name()const override{return "SourceSimplifyCasts";}
    std::vector<Batch>batches()const override{auto access=c::CurrentAccess::get();c::SimplifyCasts::Bindings values{c::FieldRead<Safe>::read(access,fields_.get<0>()),c::FieldRead<Bind>::read(access,fields_.get<1>())};return {{"SimplifyCasts",fixed_point(50),{planning_node<c::SimplifyCasts>(values)}}};}
private:c::PlanningFields<Safe,Bind> fields_;
};
auto annotated_attr(const char *name,d::LogicalType type,c::TypeAnnotationsPtr annotations){return planning_node<c::AttributeReference>(name,type,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},std::move(annotations));}
void shapes(Fixture &f){
    check(value(rule(f)->apply(project(cast(f,f.a,d::LogicalType::INTEGER),f.leaf)))==f.a,"identity cast removed from bound native no-op");
    auto unbound=planning_node<c::Cast>(f.a,d::LogicalType::INTEGER);auto unbound_plan=project(unbound,f.leaf);check(rule(f)->apply(unbound_plan)==unbound_plan,"unbound cast cannot invent native facts");
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::LIST(d::LogicalType::INTEGER),d::LogicalType::MAP(d::LogicalType::VARCHAR,d::LogicalType::INTEGER)}){
        for(bool tighten:{false,true}){
            auto from=type.id()==d::LogicalTypeId::MAP?c::TypeAnnotations::map(type,tighten):c::TypeAnnotations::collection(type,tighten);
            auto to=type.id()==d::LogicalTypeId::MAP?c::TypeAnnotations::map(type,!tighten):c::TypeAnnotations::collection(type,!tighten);
            auto a=annotated_attr("a",type,from);auto leaf=planning_node<c::LocalRelation>(Attrs{a});auto expression=cast(f,a,type,c::CastMode::Native,to);auto original=project(expression,leaf);auto result=rule(f)->apply(original);
            check(tighten?value(result)==expression:value(result)==a,"source collection annotation relaxation removes, tightening preserves cast");
        }
    }
    auto inner=cast(f,f.a,d::LogicalType::BIGINT);auto outer=cast(f,inner,d::LogicalType::DECIMAL(22,1));
    outer->set_tag_value(c::Cast::user_specified_cast,std::monostate{});
    auto simplified=planning_cast<const c::Cast>(value(rule(f)->apply(project(outer,f.leaf))));check(simplified&&simplified->child()==f.a&&simplified->binding_matches_input()&&simplified->data_type()==outer->data_type(),"rebound single cast keeps outer target");
    check(simplified->get_tag_value(c::Cast::user_specified_cast).has_value(),"outer cast tags survive direct rebinding");
    check(value(rule(f)->apply(project(planning_node<c::IsNotNull>(inner),f.leaf)))->fast_equals(*planning_node<c::IsNotNull>(f.a)),"IsNotNull drops proven numeric widening conversion");
    auto unsafe=cast(f,f.a,d::LogicalType::SMALLINT);auto notnull=project(planning_node<c::IsNotNull>(unsafe),f.leaf);check(rule(f)->apply(notnull)==notnull,"IsNotNull retains narrowing conversion and possible error");
    auto throwing=planning_node<c::AssertNotNull>(f.a);auto wrapped=cast(f,throwing,d::LogicalType::BIGINT);auto unwrapped=value(rule(f)->apply(project(planning_node<c::IsNotNull>(wrapped),f.leaf)));
    check(unwrapped->fast_equals(*planning_node<c::IsNotNull>(throwing)),"IsNotNull retains original child assertion error");
    rejects([&]{planning_node<c::SimplifyCasts>()->apply(project(outer,f.leaf));},"widening qualification service");
    auto bad=bindings(f);auto access=c::CurrentAccess::get();bad.bind_cast=decltype(bad.bind_cast)::make(access,c::qualify_native(f.owner),[](e::PlanningOwnerAccess &,const NativeCapture &capture,const e::PlanningBorrow<const c::Cast> &node)->e::PlanningBorrow<const c::Cast>{return compiler_for(capture).bind_cast(planning_node<c::Cast>(number(3),node->data_type()));});
    rejects([&]{planning_node<c::SimplifyCasts>(bad)->apply(project(outer,f.leaf));},"incompatible descriptor");
    auto facts=*inner->native_binding();facts.safe_numeric_widening=false;auto conservative=inner->with_native_binding(facts);check(!inner->fast_equals(*conservative)&&inner->hash_code()!=conservative->hash_code(),"native numeric proof participates in immutable identity");
    auto original=project(planning_node<c::IsNotNull>(conservative),f.leaf);check(rule(f)->apply(original)==original,"missing proof keeps legal conversion");
    for(const auto &types:std::vector<std::tuple<d::LogicalType,d::LogicalType,d::LogicalType>>{
        {d::LogicalType::DATE,d::LogicalType::DECIMAL(10,2),d::LogicalType::DECIMAL(24,2)},
        {d::LogicalType::DATE,d::LogicalType::TIMESTAMP,d::LogicalType::VARCHAR},
        {d::LogicalType::TIMESTAMP,d::LogicalType::BIGINT,d::LogicalType::VARCHAR}}){
        auto a=attr("a",true,std::get<0>(types));auto leaf=planning_node<c::LocalRelation>(Attrs{a});
        auto expression=cast(f,cast(f,a,std::get<1>(types)),std::get<2>(types));auto original=project(expression,leaf);
        check(value(rule(f)->apply(original))==expression,"source Date/Timestamp chains remain outside numeric cast simplification; no unsupported execution claim");
    }
    rejects([&]{rule(f)->apply(nullptr);},"null SimplifyCasts");
}
struct Chain{d::LogicalType source,middle,target;bool simplifies;};
void native_chains(Fixture &f){
    const std::vector<Chain> cases{
        {d::LogicalType::INTEGER,d::LogicalType::DECIMAL(18,1),d::LogicalType::DECIMAL(19,1),true},
        {d::LogicalType::INTEGER,d::LogicalType::BIGINT,d::LogicalType::DECIMAL(22,1),true},
        {d::LogicalType::DECIMAL(18,2),d::LogicalType::DECIMAL(20,2),d::LogicalType::DECIMAL(24,2),true},
        {d::LogicalType::INTEGER,d::LogicalType::SMALLINT,d::LogicalType::BIGINT,false},
        {d::LogicalType::DECIMAL(18,2),d::LogicalType::DECIMAL(10,2),d::LogicalType::DECIMAL(24,2),false},
        {d::LogicalType::UBIGINT,d::LogicalType::BIGINT,d::LogicalType::HUGEINT,false},
        {d::LogicalType::BIGINT,d::LogicalType::FLOAT,d::LogicalType::DOUBLE,false},
        {d::LogicalType::HUGEINT,d::LogicalType::DECIMAL(38,0),d::LogicalType::DECIMAL(38,1),false}};
    for(const auto &test:cases){
        auto a=attr("value",true,test.source);auto leaf=planning_node<c::LocalRelation>(Attrs{a});
        for(auto mode:{c::CastMode::Native,c::CastMode::Try}){
            auto inner=cast(f,a,test.middle,mode),outer=cast(f,inner,test.target,mode);auto original=project(outer,leaf);auto optimized=planning_node<Executor>(f)->execute(original);auto result=planning_cast<const c::Cast>(value(optimized));
            check(result&&(result->child()==a)==test.simplifies&&result->mode()==mode,"source chain matching with native widening domain");
            Rows rows{{d::Value(test.source)},{d::Value::INTEGER(1).DefaultCastAs(test.source)},{d::Value::INTEGER(1).DefaultCastAs(test.source)},{d::Value::INTEGER(7).DefaultCastAs(test.source)}};
            for(bool empty:{false,true})check(execute_branch(f,original,leaf,empty?Rows{}:rows)==execute_branch(f,optimized,leaf,empty?Rows{}:rows),"native chain rewrite preserves output types and NULL/duplicate/empty values");
        }
    }
    for(const auto &types:std::vector<std::pair<d::LogicalType,d::LogicalType>>{{d::LogicalType::INTEGER,d::LogicalType::BIGINT},{d::LogicalType::INTEGER,d::LogicalType::DECIMAL(18,1)},{d::LogicalType::DECIMAL(18,0),d::LogicalType::BIGINT}}){
        const auto &source=types.first;auto a=attr("value",true,source);auto leaf=planning_node<c::LocalRelation>(Attrs{a});auto expression=cast(f,a,types.second);auto original=project(planning_node<c::IsNotNull>(expression),leaf);auto optimized=planning_node<Executor>(f)->execute(original);
        check(value(optimized)->fast_equals(*planning_node<c::IsNotNull>(a)),"source IsNotNull numeric widening cases");Rows rows{{d::Value(source)},{d::Value::INTEGER(7).DefaultCastAs(source)}};
        check(execute_branch(f,original,leaf,rows)==execute_branch(f,optimized,leaf,rows),"native IsNotNull conversion removal equivalence");
    }
    auto a=attr("value",true,d::LogicalType::BIGINT);auto leaf=planning_node<c::LocalRelation>(Attrs{a});auto original=project(cast(f,cast(f,a,d::LogicalType::FLOAT),d::LogicalType::DOUBLE),leaf);auto optimized=planning_node<Executor>(f)->execute(original);
    Rows rows{{d::Value::BIGINT(16777217)},{d::Value::BIGINT(std::numeric_limits<int64_t>::max())}};
    auto direct=project(cast(f,a,d::LogicalType::DOUBLE),leaf);check(execute_branch(f,original,leaf,rows)!=execute_branch(f,direct,leaf,rows),"native floating intermediate can lose precision, source linear priority cannot be imported blindly");
    check(execute_branch(f,original,leaf,rows)==execute_branch(f,optimized,leaf,rows),"floating intermediate remains intact");
}
void native_containers(Fixture &f){
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::LIST(d::LogicalType::INTEGER),d::LogicalType::MAP(d::LogicalType::VARCHAR,d::LogicalType::INTEGER)}){
        const bool map=type.id()==d::LogicalTypeId::MAP;
        auto from=map?c::TypeAnnotations::map(type,false):c::TypeAnnotations::collection(type,false);
        auto to=map?c::TypeAnnotations::map(type,true):c::TypeAnnotations::collection(type,true);
        auto a=annotated_attr("a",type,from);auto leaf=planning_node<c::LocalRelation>(Attrs{a});auto original=project(cast(f,a,type,c::CastMode::Native,to),leaf);auto optimized=planning_node<Executor>(f)->execute(original);
        check(value(optimized)==a,"native container case actually removes nullable relaxation cast");
        auto nonnull=map?d::Value::MAP(d::LogicalType::VARCHAR,d::LogicalType::INTEGER,{d::Value("k")},{d::Value::INTEGER(1)}):d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(1),d::Value::INTEGER(2)});
        Rows rows{{d::Value(type)},{nonnull},{nonnull}};
        check(execute_branch(f,original,leaf,rows)==execute_branch(f,optimized,leaf,rows),"native LIST/MAP nullable relaxation Task values");
    }
}
void native_failure_boundaries(Fixture &f){
    struct Failure{d::LogicalType from,to;d::Value value;};
    for(const auto &test:std::vector<Failure>{
        {d::LogicalType::INTEGER,d::LogicalType::SMALLINT,d::Value::INTEGER(32768)},
        {d::LogicalType::DECIMAL(18,2),d::LogicalType::DECIMAL(10,2),d::Value("999999999999.99").DefaultCastAs(d::LogicalType::DECIMAL(18,2))},
        {d::LogicalType::HUGEINT,d::LogicalType::DECIMAL(38,0),d::Value("170141183460469231731687303715884105727").DefaultCastAs(d::LogicalType::HUGEINT)}}){
        auto a=attr("a",true,test.from);auto leaf=planning_node<c::LocalRelation>(Attrs{a});Rows rows{{test.value}};
        for(auto mode:{c::CastMode::Native,c::CastMode::Try}){
            auto original=project(planning_node<c::IsNotNull>(cast(f,a,test.to,mode)),leaf);auto optimized=planning_node<Executor>(f)->execute(original);
            check(value(original)->fast_equals(*value(optimized)),"unsafe narrowing and HUGEINT range cast remain under IsNotNull");
            if(mode==c::CastMode::Try){auto before=execute_branch(f,original,leaf,rows);check(before==std::vector<std::string>{"false"}&&before==execute_branch(f,optimized,leaf,rows),"TRY_CAST overflow stays NULL and IsNotNull stays false");}
            else{
                auto fail=[&](const Plan &plan){try{execute_branch(f,plan,leaf,rows);}catch(const d::Exception &error){auto type=d::ErrorData(error).Type();check(type==d::ExceptionType::CONVERSION||type==d::ExceptionType::OUT_OF_RANGE,"native narrowing must fail with conversion/range error");return type;}throw std::runtime_error("expected native narrowing failure");};
                check(fail(original)==fail(optimized),"ordinary narrowing preserves native failure classification");
            }
        }
    }
}
bool constant_cast(d::Vector &,d::Vector &result,d::idx_t count,d::CastParameters &){result.Reference(d::Value::INTEGER(42).DefaultCastAs(result.GetType()),d::count_t(count));return true;}
void custom_casts(){
    for(int edge=0;edge<3;++edge){
        Fixture f;d::LogicalType source=d::LogicalType::INTEGER,middle=d::LogicalType::BIGINT,target=d::LogicalType::DECIMAL(22,1);
        auto from=edge==1?middle:source,to=edge==0?middle:target;
        d::CastFunctionSet::Get(*f.connection.context).RegisterCastFunction(from,to,d::BoundCastInfo(constant_cast));
        auto a=attr("a");auto leaf=planning_node<c::LocalRelation>(Attrs{a});auto inner=cast(f,a,middle),outer=cast(f,inner,target);auto original=project(outer,leaf);auto actual=rule(f)->apply(original);
        check(value(actual)==outer,"registered first/second/direct conversion prevents unsafe collapse");
        if(edge==2)check(inner->native_binding()->safe_numeric_widening&&outer->native_binding()->safe_numeric_widening,"direct edge override is independent of original edge proofs");
        Rows rows{{1},{2},{d::Value(d::LogicalType::INTEGER)}};
        check(execute_branch(f,original,leaf,rows)==execute_branch(f,actual,leaf,rows),"custom conversion retained by actual native Tasks");
        check(execute_branch(f,original,leaf,rows)!=execute_branch(f,project(cast(f,a,target),leaf),leaf,rows),"registered callback changes values and disproves unguarded two-cast collapse");
    }
}
int forbidden_bind_calls=0;
d::BoundCastInfo throwing_direct_bind(d::BindCastInput &,const d::LogicalType &,const d::LogicalType &){++forbidden_bind_calls;throw std::runtime_error("unused direct cast bind executed");}
void unused_direct_bind(){
    Fixture f;forbidden_bind_calls=0;d::CastFunctionSet::Get(*f.connection.context).RegisterCastFunction(d::LogicalType::INTEGER,d::LogicalType::DECIMAL(22,1),throwing_direct_bind);
    auto a=attr("a");auto leaf=planning_node<c::LocalRelation>(Attrs{a});auto original=project(cast(f,cast(f,a,d::LogicalType::BIGINT),d::LogicalType::DECIMAL(22,1)),leaf);
    check(forbidden_bind_calls==0,"original two cast edges do not bind unused direct conversion");
    auto optimized=rule(f)->apply(original);check(value(optimized)==value(original)&&forbidden_bind_calls==0,"optional simplification must reject unused override before invoking its bind callback");
    check(execute_branch(f,original,leaf,Rows{{1},{2}})==execute_branch(f,optimized,leaf,Rows{{1},{2}}),"legal original native Task remains executable with failing unused conversion");
}
// Source assertion map: Spark UnwrapCastInBinaryComparisonSuite's range,
// rounding, IN and SPARK-42597/46069/46502 cases. Expected execution comes
// from the original fixed DuckDB expression, not from the replacement tree.
void unwrap_complete_rule(Fixture &f) {
    using Rule = c::UnwrapCastInBinaryComparison;
    auto access = c::CurrentAccess::get();
    auto binder = Rule::ComparisonBinder::make(access, c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &, const NativeCapture &capture, e::PlanningBorrow<const c::BinaryComparison> request)
            -> e::PlanningBorrow<const c::BinaryComparison> { return compiler_for(capture).bind_comparison(request); });
    auto in_binder = Rule::InBinder::make(access, c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &, const NativeCapture &capture, e::PlanningBorrow<const c::In> request)
            -> e::PlanningBorrow<const c::In> { return compiler_for(capture).bind_in(request); });
    auto set_binder = Rule::InSetBinder::make(access, c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &, const NativeCapture &capture, e::PlanningBorrow<const c::InSet> request)
            -> e::PlanningBorrow<const c::InSet> { return compiler_for(capture).bind_in_set(request); });
    auto numeric = Rule::NumericLiteral::make(access, c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &, const NativeCapture &capture, e::PlanningBorrow<const c::Cast> conversion,
                e::PlanningBorrow<const c::Literal> literal) -> Rule::NumericEvaluation {
            return compiler_for(capture).unwrap_numeric_literal(conversion, literal);
        });
    auto qualification = Rule::NumericQualification::make(access, c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &, const NativeCapture &capture, e::PlanningBorrow<const c::Cast> conversion) -> bool {
            return compiler_for(capture).can_unwrap_numeric_cast(conversion);
        });
    auto temporal = Rule::TemporalLiteral::make(access, c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &, const NativeCapture &capture, e::PlanningBorrow<const c::Cast> conversion,
                e::PlanningBorrow<const c::Literal> literal) -> Rule::TemporalEvaluation {
            return compiler_for(capture).unwrap_temporal_literal(conversion, literal);
        });
    auto complete = planning_node<Rule>(binder, in_binder, set_binder, Rule::FloatingLiteral{}, Rule::FloatingQualification{},
        Rule::RoundedFloating{}, Rule::FloatingEndpoint{}, Rule::BooleanQualification{}, Rule::BooleanFloatingOrder{},
        Rule::DecimalLiteral{}, Rule::DecimalQualification{}, Rule::RoundedDecimal{}, numeric, qualification, temporal);
    const auto compare = [&](int op, Expr left, Expr right) -> e::PlanningBorrow<const c::BinaryComparison> {
        switch (op) {
        case 0: return f.compiler.bind_comparison(planning_node<c::EqualTo>(left, right));
        case 1: return f.compiler.bind_comparison(planning_node<c::EqualNullSafe>(left, right));
        case 2: return f.compiler.bind_comparison(planning_node<c::GreaterThan>(left, right));
        case 3: return f.compiler.bind_comparison(planning_node<c::GreaterThanOrEqual>(left, right));
        case 4: return f.compiler.bind_comparison(planning_node<c::LessThan>(left, right));
        default: return f.compiler.bind_comparison(planning_node<c::LessThanOrEqual>(left, right));
        }
    };
    const auto equivalent = [&](Expr before, Expr after, const Attrs &columns, const std::vector<d::Value> &rows) {
        lemo::CatalystExpressionCompiler compiler(f.connection, c::AttributeSeq(columns));
        d::DataChunk input;
        input.Initialize(d::Allocator::DefaultAllocator(), {columns[0]->data_type()});
        for (size_t row = 0; row < rows.size(); ++row) input.SetValue(0, row, rows[row]);
        input.SetChildCardinality(rows.size());
        const auto execute = [&](const Expr &expression) {
            auto native = compiler.compile(expression);
            auto output = d::make_uniq<d::DataChunk>();
            output->Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BOOLEAN});
            f.connection.context->RunFunctionInTransaction([&] {
                d::ExpressionExecutor executor(*f.connection.context, *native); executor.Execute(input, *output);
            });
            return output;
        };
        const auto original = execute(before), replacement = execute(after);
        for (size_t row = 0; row < rows.size(); ++row)
            check(d::Value::NotDistinctFrom(original->GetValue(0, row), replacement->GetValue(0, row)), "complete rule preserves native values and NULLs");
    };
    std::vector<std::pair<d::LogicalType, d::LogicalType>> pairs;
    const std::vector<d::LogicalType> integers{d::LogicalType::TINYINT, d::LogicalType::SMALLINT, d::LogicalType::INTEGER, d::LogicalType::BIGINT};
    for (size_t i = 0; i < integers.size(); ++i) {
        pairs.emplace_back(integers[i], d::LogicalType::DECIMAL(i == 0 ? 5 : i == 1 ? 7 : i == 2 ? 12 : 22, 2));
        pairs.emplace_back(d::LogicalType::DECIMAL(i == 0 ? 2 : i == 1 ? 4 : i == 2 ? 9 : 18, 0), integers[i]);
        for (size_t j = i; j < integers.size(); ++j) pairs.emplace_back(integers[i], integers[j]);
        pairs.emplace_back(d::LogicalType::BOOLEAN, integers[i]);
    }
    for (auto target : std::initializer_list<d::LogicalType>{d::LogicalType::FLOAT, d::LogicalType::DOUBLE, d::LogicalType::DECIMAL(4, 2), d::LogicalType::DECIMAL(2, 2)})
        pairs.emplace_back(d::LogicalType::BOOLEAN, target);
    pairs.emplace_back(d::LogicalType::FLOAT, d::LogicalType::FLOAT);
    pairs.emplace_back(d::LogicalType::FLOAT, d::LogicalType::DOUBLE);
    pairs.emplace_back(d::LogicalType::DOUBLE, d::LogicalType::DOUBLE);
    pairs.emplace_back(d::LogicalType::DECIMAL(4, 1), d::LogicalType::DECIMAL(8, 3));
    pairs.emplace_back(d::LogicalType::DECIMAL(4, 1), d::LogicalType::DECIMAL(4, 1));
    for (size_t i = 0; i < 3; ++i) {
        if (i < 2) pairs.emplace_back(integers[i], d::LogicalType::FLOAT);
        pairs.emplace_back(integers[i], d::LogicalType::DOUBLE);
    }
    for (const auto &pair : pairs) {
        const auto column = attr("complete", true, pair.first);
        const auto local = planning_node<c::LocalRelation>(Attrs{column});
        const auto conversion = cast(f, column, pair.second);
        if (!f.compiler.can_unwrap_numeric_cast(conversion))
            throw std::runtime_error("source numeric pair lacks native qualification: " +
                pair.first.ToString() + " -> " + pair.second.ToString());
        std::vector<d::Value> rows{d::Value(pair.first)};
        for (int v : {-2, -1, 0, 1, 2}) rows.push_back(d::Value::INTEGER(v).DefaultCastAs(pair.first));
        std::vector<d::Value> constants;
        for (const char *text : {"-200", "-128", "-1.6", "-1.5", "-1.4", "-0.5", "0", "0.005", "0.01", "0.5", "1", "1.4", "1.5", "1.6", "127", "128", "200"}) {
            const auto constant = d::Value(text).DefaultTryCastAs(pair.second);
            if (constant) constants.push_back(*constant);
        }
        // Source boundaries are evaluated natively, including BIGINT and NaN.
        for (const char *text : {"-9223372036854775808", "9223372036854775807", "-32768", "32767", "-2147483648", "2147483647", "NaN", "-Infinity", "Infinity"}) {
            const auto row = d::Value(text).DefaultTryCastAs(pair.first);
            if (row) rows.push_back(*row);
            const auto constant = d::Value(text).DefaultTryCastAs(pair.second);
            if (constant) constants.push_back(*constant);
        }
        for (const auto &constant : constants) for (int op = 0; op < 6; ++op) for (bool reversed : {false, true}) {
            const auto bound = literal(constant);
            const auto before = compare(op, reversed ? bound : Expr(conversion), reversed ? Expr(conversion) : bound);
            const auto original = project(before, local);
            const auto rewritten = complete->apply(original);
            check(original->same_output(*rewritten) && value(rewritten)->resolved(), "complete comparison preserves output and native binding");
            if (f.compiler.unwrap_numeric_literal(conversion, planning_cast<const c::Literal>(bound)))
                check(!value(rewritten)->fast_equals(*before), "qualified numeric evaluation follows source rewrite");
            check(complete->apply(rewritten) == rewritten, "complete numeric comparison reaches fixed point");
            equivalent(before, value(rewritten), Attrs{column}, rows);
        }
        for (bool hashed : {false, true}) for (bool legacy : {false, true}) {
            std::vector<d::Value> values{d::Value(pair.second)};
            values.insert(values.end(), constants.begin(), constants.end());
            Expr before;
            if (hashed) before = f.compiler.bind_in_set(planning_node<c::InSet>(conversion, c::LiteralValueSet(values), legacy));
            else {
                c::Expression::Children list;
                for (const auto &v : values) list.push_back(literal(v));
                before = f.compiler.bind_in(planning_node<c::In>(conversion, list, legacy));
            }
            const auto original = project(before, local);
            const auto rewritten = complete->apply(original);
            check(!value(rewritten)->fast_equals(*before), "complete numeric membership removes qualified Cast");
            equivalent(before, value(rewritten), Attrs{column}, rows);
        }
    }
    for (const auto &pair : std::vector<std::pair<d::LogicalType, d::LogicalType>>{
            {d::LogicalType::INTEGER, d::LogicalType::FLOAT}, {d::LogicalType::BIGINT, d::LogicalType::FLOAT},
            {d::LogicalType::BIGINT, d::LogicalType::DOUBLE}, {d::LogicalType::BIGINT, d::LogicalType::DECIMAL(19, 0)},
            {d::LogicalType::DECIMAL(3, 0), d::LogicalType::TINYINT}}) {
        const auto column = attr("rejected", true, pair.first);
        const auto conversion = cast(f, column, pair.second);
        check(!f.compiler.can_unwrap_numeric_cast(conversion), "Spark rejected numeric domain remains rejected");
    }
    {
        const auto column = attr("n", true, d::LogicalType::TINYINT);
        const auto conversion = cast(f, column, d::LogicalType::DECIMAL(5, 2));
        const auto local = planning_node<c::LocalRelation>(Attrs{column});
        const auto fractional = literal(d::Value("1.6").DefaultCastAs(conversion->data_type()));
        const auto original = project(compare(0, conversion, fractional), local);
        check(bool(planning_cast<const c::And>(value(complete->apply(original)))), "fractional integral Decimal equality uses source falseIfNotNull");
        for (int op = 2; op < 6; ++op) for (bool reversed : {false, true}) {
            const auto before = compare(op, reversed ? fractional : Expr(conversion), reversed ? Expr(conversion) : fractional);
            const auto after = value(complete->apply(project(before, local)));
            // DuckDB rounds 1.6 to 2: Spark cmp<0 => >/>= use >=2,
            // </<= use <2, restoring the original operand direction.
            const bool source_greater = reversed ? op >= 4 : op < 4;
            const bool expected_ge = source_greater && !reversed;
            const bool expected_le = source_greater && reversed;
            const bool expected_lt = !source_greater && !reversed;
            check(expected_ge ? bool(planning_cast<const c::GreaterThanOrEqual>(after)) :
                expected_le ? bool(planning_cast<const c::LessThanOrEqual>(after)) :
                expected_lt ? bool(planning_cast<const c::LessThan>(after)) : bool(planning_cast<const c::GreaterThan>(after)),
                "rounding preserves exact Spark comparison shape in both directions");
            const auto binary = planning_cast<const c::BinaryComparison>(after);
            check((reversed ? binary->right() : binary->left()) == column &&
                d::Value::NotDistinctFrom(planning_cast<const c::Literal>(reversed ? binary->left() : binary->right())->value(), d::Value::TINYINT(2)),
                "rounded comparison moves native constant without changing source identity");
        }
        const auto null_comparison = project(compare(0, conversion, literal(d::Value(conversion->data_type()))), local);
        check(complete->apply(null_comparison) == null_comparison, "complete numeric comparison retains NULL literal");
        const auto nonliteral = f.compiler.bind_in(planning_node<c::In>(conversion, c::Expression::Children{
            cast(f, literal(d::Value::TINYINT(1)), conversion->data_type())}));
        const auto nonliteral_plan = project(nonliteral, local);
        check(complete->apply(nonliteral_plan) == nonliteral_plan, "complete IN retains nonliteral list expressions");
        const auto empty = project(f.compiler.bind_in(planning_node<c::In>(conversion, c::Expression::Children{})), local);
        check(complete->apply(empty) == empty, "complete IN preserves empty-list evaluation");
        const auto no_qualification = planning_node<Rule>(binder, in_binder, set_binder, Rule::FloatingLiteral{}, Rule::FloatingQualification{},
            Rule::RoundedFloating{}, Rule::FloatingEndpoint{}, Rule::BooleanQualification{}, Rule::BooleanFloatingOrder{},
            Rule::DecimalLiteral{}, Rule::DecimalQualification{}, Rule::RoundedDecimal{}, numeric);
        const auto fresh = project(compare(0, conversion, fractional), local);
        check(no_qualification->apply(fresh) == fresh, "constant proof never substitutes for column qualification");
        Fixture custom;
        const auto custom_cast = cast(custom, column, d::LogicalType::DECIMAL(5, 2));
        forbidden_bind_calls = 0;
        d::CastFunctionSet::Get(*custom.connection.context).RegisterCastFunction(
            d::LogicalType::DECIMAL(5, 2), d::LogicalType::TINYINT, throwing_direct_bind);
        check(!custom.compiler.can_unwrap_numeric_cast(custom_cast) && forbidden_bind_calls == 0,
            "complete numeric qualification rejects unused inverse overrides before invoking binder");
    }
    for (const auto &target : std::initializer_list<d::LogicalType>{d::LogicalType::FLOAT, d::LogicalType::DOUBLE, d::LogicalType::DECIMAL(4, 2)}) {
        Fixture custom;
        const auto column = attr("boolean_inverse", true, d::LogicalType::BOOLEAN);
        const auto conversion = cast(custom, column, target);
        const auto middle = planning_cast<const c::Literal>(literal(d::Value("0.5").DefaultCastAs(target)));
        forbidden_bind_calls = 0;
        d::CastFunctionSet::Get(*custom.connection.context).RegisterCastFunction(target, d::LogicalType::BOOLEAN, throwing_direct_bind);
        check(!custom.compiler.can_unwrap_numeric_cast(conversion) && !custom.compiler.unwrap_numeric_literal(conversion, middle) && forbidden_bind_calls == 0,
            "Boolean interior constant cannot invoke unused inverse custom binder");
    }
    // SPARK-42597: timestamp->date intervals and nullable NULL-safe equality.
    for (bool nullable : {false, true}) {
        const auto column = attr("ts", nullable, d::LogicalType::TIMESTAMP);
        const auto local = planning_node<c::LocalRelation>(Attrs{column});
        const auto conversion = cast(f, column, d::LogicalType::DATE);
        const auto date = literal(d::Value("2023-01-01").DefaultCastAs(d::LogicalType::DATE));
        std::vector<d::Value> rows;
        if (nullable) rows.emplace_back(d::LogicalType::TIMESTAMP);
        for (const char *text : {"2022-12-31 23:59:59.999999", "2023-01-01 00:00:00", "2023-01-01 12:34:56", "2023-01-02 00:00:00", "-infinity", "infinity"})
            rows.push_back(d::Value(text).DefaultCastAs(d::LogicalType::TIMESTAMP));
        for (int op = 0; op < 6; ++op) for (bool reversed : {false, true}) {
            const auto before = compare(op, reversed ? date : Expr(conversion), reversed ? Expr(conversion) : date);
            const auto rewritten = value(complete->apply(project(before, local)));
            check(op == 1 && nullable ? rewritten == before : !rewritten->fast_equals(*before), "timestamp date branch preserves source nullable qualification");
            equivalent(before, rewritten, Attrs{column}, rows);
        }
    }
    // Native DATE overflow is observable; Spark's SPARK-46069 forms are
    // translated but not qualified for an unconstrained native DATE column.
    const auto date_column = attr("date", true, d::LogicalType::DATE);
    const auto date_cast = cast(f, date_column, d::LogicalType::TIMESTAMP);
    const auto date_local = planning_node<c::LocalRelation>(Attrs{date_column});
    for (const char *text : {"2023-01-01 00:00:00", "2023-01-01 00:00:30"}) for (int op = 0; op < 6; ++op) {
        const auto before = compare(op, date_cast, literal(d::Value(text).DefaultCastAs(d::LogicalType::TIMESTAMP)));
        check(value(complete->apply(project(before, date_local))) == before, "native DATE overflow qualification retains original cast");
    }
    // SPARK-46502: builtin timestamp/timestamp_ntz edges use native round trips.
    // Time-zone extension casts are separately rejected before inverse binding.
    const auto ts_column = attr("ts", true, d::LogicalType::TIMESTAMP);
    const auto ts_cast = cast(f, ts_column, d::LogicalType::TIMESTAMP_TZ);
    const auto ts_literal = planning_cast<const c::Literal>(literal(d::Value("2023-01-01 00:00:00+00").DefaultCastAs(d::LogicalType::TIMESTAMP_TZ)));
    const auto proof = f.compiler.unwrap_temporal_literal(ts_cast, ts_literal);
    bool timestamp_builtin = false;
    f.connection.context->RunFunctionInTransaction([&] {
        const auto &casts = d::CastFunctionSet::Get(*f.connection.context);
        timestamp_builtin = !casts.CanOverrideDefaultCast(d::LogicalType::TIMESTAMP, d::LogicalType::TIMESTAMP_TZ) &&
            !casts.CanOverrideDefaultCast(d::LogicalType::TIMESTAMP_TZ, d::LogicalType::TIMESTAMP);
    });
    check(bool(proof) == timestamp_builtin, "timestamp proof cannot silently skip a builtin source edge");
    for (int op = 0; op < 6; ++op) {
        const auto before = compare(op, ts_cast, ts_literal);
        const auto after = value(complete->apply(project(before, planning_node<c::LocalRelation>(Attrs{ts_column}))));
        check(timestamp_builtin ? !after->fast_equals(*before) : after == before, "timestamp native qualification is explicit");
        equivalent(before, after, Attrs{ts_column}, {d::Value(d::LogicalType::TIMESTAMP), d::Value("2023-01-01 00:00:00").DefaultCastAs(d::LogicalType::TIMESTAMP)});
    }
}
void unwrap_integral_comparisons(Fixture &f) {
    using Rule = c::UnwrapCastInBinaryComparison;
    auto access = c::CurrentAccess::get();
    auto binder = Rule::ComparisonBinder::make(access, c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &, const NativeCapture &capture, e::PlanningBorrow<const c::BinaryComparison> request)
                -> e::PlanningBorrow<const c::BinaryComparison> { return compiler_for(capture).bind_comparison(request); });
    auto in_binder = Rule::InBinder::make(access, c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &,const NativeCapture &capture,e::PlanningBorrow<const c::In> request)
                -> e::PlanningBorrow<const c::In> { return compiler_for(capture).bind_in(request); });
    auto set_binder = Rule::InSetBinder::make(access, c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &,const NativeCapture &capture,e::PlanningBorrow<const c::InSet> request)
                -> e::PlanningBorrow<const c::InSet> { return compiler_for(capture).bind_in_set(request); });
    auto unwrap = planning_node<Rule>(binder,in_binder,set_binder);
    const std::vector<d::LogicalType> types{d::LogicalType::TINYINT,d::LogicalType::SMALLINT,d::LogicalType::INTEGER,d::LogicalType::BIGINT};
    const std::vector<int64_t> minima{-128,-32768,std::numeric_limits<int32_t>::min()};
    const std::vector<int64_t> maxima{127,32767,std::numeric_limits<int32_t>::max()};
    const auto comparison = [&](int op, Expr left, Expr right) -> e::PlanningBorrow<const c::BinaryComparison> {
        switch(op) {
        case 0: return f.compiler.bind_comparison(planning_node<c::EqualTo>(left,right));
        case 1: return f.compiler.bind_comparison(planning_node<c::EqualNullSafe>(left,right));
        case 2: return f.compiler.bind_comparison(planning_node<c::LessThan>(left,right));
        case 3: return f.compiler.bind_comparison(planning_node<c::LessThanOrEqual>(left,right));
        case 4: return f.compiler.bind_comparison(planning_node<c::GreaterThan>(left,right));
        default: return f.compiler.bind_comparison(planning_node<c::GreaterThanOrEqual>(left,right));
        }
    };
    for (size_t source_index=0; source_index<3; ++source_index) for(size_t target_index=source_index+1; target_index<types.size(); ++target_index) {
        const auto source = attr("input",true,types[source_index]);
        const auto leaf = planning_node<c::LocalRelation>(Attrs{source});
        const auto conversion = cast(f,source,types[target_index]);
        check(conversion->native_binding()->safe_numeric_widening && !conversion->throwable(), "native signed widening independently qualifies");
        d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(),{types[source_index]});
        const std::vector<d::Value> inputs{d::Value(types[source_index]),
            d::Value::BIGINT(minima[source_index]).DefaultCastAs(types[source_index]),
            d::Value::INTEGER(-1).DefaultCastAs(types[source_index]),d::Value::INTEGER(0).DefaultCastAs(types[source_index]),
            d::Value::INTEGER(1).DefaultCastAs(types[source_index]),
            d::Value::BIGINT(maxima[source_index]).DefaultCastAs(types[source_index])};
        for(size_t row=0;row<inputs.size();++row) input.SetValue(0,row,inputs[row]);
        input.SetChildCardinality(inputs.size());
        const auto execute = [&](const Expr &expression) {
            lemo::CatalystExpressionCompiler compiler(f.connection,c::AttributeSeq({source}));
            auto native=compiler.compile(expression);
            auto output=d::make_uniq<d::DataChunk>();output->Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::BOOLEAN});
            f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*native);executor.Execute(input,*output);});
            return output;
        };
        for(int op=0;op<6;++op) for(bool reversed:{false,true})
            for(int64_t threshold:{minima[source_index]-1,minima[source_index],int64_t(-1),int64_t(0),int64_t(1),maxima[source_index],maxima[source_index]+1}) {
                const Expr bound=literal(d::Value::BIGINT(threshold).DefaultCastAs(types[target_index]));
                const Expr before=comparison(op,reversed?bound:Expr(conversion),reversed?Expr(conversion):bound);
                const auto original=project(before,leaf);const auto rewritten=unwrap->apply(original);const auto after=value(rewritten);
                check(original->same_output(*rewritten) && after->resolved() && !after->fast_equals(*before), "signed widening actually unwraps with stable output and binding");
                check(unwrap->apply(rewritten)->fast_equals(*rewritten),"unwrapped result is stable");
                if(threshold==minima[source_index] || threshold==maxima[source_index]) {
                    const std::vector<std::string> min_shapes{"EqualTo","EqualNullSafe","And","EqualTo","Not","Or"};
                    const std::vector<std::string> max_shapes{"EqualTo","EqualNullSafe","Not","Or","And","EqualTo"};
                    const std::vector<int> swap{0,1,4,5,2,3};const int normalized=reversed?swap[op]:op;
                    check(after->node_name()==(threshold==minima[source_index]?min_shapes[normalized]:max_shapes[normalized]),
                        "integer endpoint uses fixed Spark equality/NOT/NULL-preserving shape in either direction");
                }
                size_t uses=0;after->foreach([&](const Expr &item){if(item->fast_equals(*source))++uses;});
                check(uses==size_t(op==1 && (threshold<minima[source_index] || threshold>maxima[source_index])?0:1),
                    "comparison does not duplicate source evaluation; only safe out-of-range NULL-safe equality discards it");
                const auto expected=execute(before),actual=execute(after);
                check(expected->size()==actual->size(),"unwrapping retains native batch cardinality");
                for(size_t row=0;row<inputs.size();++row)
                    check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),"both comparison directions retain native values and NULL at signed bounds");
            }
        // Reuse the same native vector oracle for IN and INSET, including NOT.
        const auto target_value = [&](int64_t v) { return d::Value::BIGINT(v).DefaultCastAs(types[target_index]); };
        const d::Value missing(types[target_index]);
        const std::vector<std::vector<d::Value>> lists{{}, {missing}, {missing,missing},
            {target_value(1),target_value(1),target_value(maxima[source_index])},
            {target_value(minima[source_index]-1),target_value(maxima[source_index]+1)},
            {missing,target_value(maxima[source_index]+1)},
            {missing,target_value(1),target_value(maxima[source_index]+1)},
            {target_value(minima[source_index]),target_value(maxima[source_index])}};
        for(bool legacy:{false,true}) for(bool hashed:{false,true}) for(const auto &list:lists) {
            Expr membership;
            if(hashed) membership=f.compiler.bind_in_set(planning_node<c::InSet>(conversion,c::LiteralValueSet(list),legacy));
            else {
                c::Expression::Children items;for(const auto &item:list)items.push_back(literal(item));
                membership=f.compiler.bind_in(planning_node<c::In>(conversion,items,legacy));
            }
            for(bool negate:{false,true}) {
                const Expr before=negate?Expr(planning_node<c::Not>(membership)):membership;
                auto original=project(before,leaf);auto rewritten=unwrap->apply(original);auto after=value(rewritten);
                check(original->same_output(*rewritten) && after->resolved(),"membership rewrite preserves output and valid native bindings");
                size_t uses=0;after->foreach([&](const Expr &item){if(item->fast_equals(*source))++uses;});
                check(uses==1,"membership and NOT retain exactly one static source evaluation site");
                if(list.empty())check(after==before,"empty IN/INSET retains original legacy evaluation behavior");
                else check(!after->fast_equals(*before),"nonempty signed membership actually removes widening Cast");
                const auto expected=execute(before),actual=execute(after);
                check(expected->size()==actual->size(),"membership retains native cardinality");
                for(size_t row=0;row<inputs.size();++row)
                    check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),
                        "IN/INSET and NOT preserve native NULL, duplicate, endpoint and out-of-range results");
                check(unwrap->apply(rewritten)->fast_equals(*rewritten),"membership rewrite converges without reusing wide binding");
            }
        }
        for(const Expr &other:{literal(d::Value(types[target_index]))}) {
            const auto original=project(comparison(0,conversion,other),leaf);
            check(unwrap->apply(original)==original,"NULL literal comparison stays unchanged");
        }
    }
    auto floating = Rule::FloatingLiteral::make(access,c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &,const NativeCapture &capture,e::PlanningBorrow<const c::Cast> conversion,
                e::PlanningBorrow<const c::Literal> literal) -> std::optional<d::Value> {
            return compiler_for(capture).unwrap_floating_literal(conversion,literal);
        });
    auto floating_qualification=Rule::FloatingQualification::make(access,c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &,const NativeCapture &capture,e::PlanningBorrow<const c::Cast> conversion) {
            return compiler_for(capture).is_lossless_floating_widening(conversion);
        });
    auto floating_rule=planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification);
    auto rounded=Rule::RoundedFloating::make(access,c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &,const NativeCapture &capture,e::PlanningBorrow<const c::Cast> conversion,
                e::PlanningBorrow<const c::Literal> literal) -> std::optional<std::pair<d::Value,int>> {
            return compiler_for(capture).rounded_floating_literal(conversion,literal);
        });
    auto rounded_rule=planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded);
    auto endpoint=Rule::FloatingEndpoint::make(access,c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &,const NativeCapture &capture,e::PlanningBorrow<const c::Cast> conversion,e::PlanningBorrow<const c::Literal> literal) {
            return compiler_for(capture).floating_comparison_endpoint(conversion,literal);
        });
    auto endpoint_rule=planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint);
    auto boolean=Rule::BooleanQualification::make(access,c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &,const NativeCapture &capture,e::PlanningBorrow<const c::Cast> conversion) {
            return compiler_for(capture).is_lossless_boolean_numeric_cast(conversion);
        });
    auto boolean_order=Rule::BooleanFloatingOrder::make(access,c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &,const NativeCapture &capture,e::PlanningBorrow<const c::Cast> conversion,e::PlanningBorrow<const c::Literal> literal)
                -> std::optional<std::pair<int,int>> {return compiler_for(capture).boolean_floating_literal_order(conversion,literal);});
    auto boolean_rule=planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_order);
    auto boolean_targets=types;boolean_targets.push_back(d::LogicalType::FLOAT);boolean_targets.push_back(d::LogicalType::DOUBLE);
    for(const auto &target:boolean_targets) {
        auto column=attr("boolean",true,d::LogicalType::BOOLEAN);auto local=planning_node<c::LocalRelation>(Attrs{column});
        auto conversion=cast(f,column,target);
        check(f.compiler.is_lossless_boolean_numeric_cast(conversion),"default Boolean numeric conversion independently qualifies");
        d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::BOOLEAN});
        input.SetValue(0,0,d::Value(d::LogicalType::BOOLEAN));input.SetValue(0,1,d::Value::BOOLEAN(false));
        input.SetValue(0,2,d::Value::BOOLEAN(true));input.SetValue(0,3,d::Value::BOOLEAN(false));input.SetChildCardinality(4);
        const auto execute=[&](const Expr &expression) {
            lemo::CatalystExpressionCompiler compiler(f.connection,c::AttributeSeq({column}));auto native=compiler.compile(expression);
            auto output=d::make_uniq<d::DataChunk>();output->Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::BOOLEAN});
            f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*native);executor.Execute(input,*output);});return output;
        };
        for(int64_t threshold:{int64_t(-128),int64_t(-2),int64_t(-1),int64_t(0),int64_t(1),int64_t(2),int64_t(127)})
            for(int op=0;op<6;++op) for(bool reversed:{false,true}) {
                const Expr bound=literal(d::Value::BIGINT(threshold).DefaultCastAs(target));
                const Expr before=comparison(op,reversed?bound:Expr(conversion),reversed?Expr(conversion):bound);
                const auto original=project(before,local);const auto rewritten=boolean_rule->apply(original);const auto after=value(rewritten);
                check(!after->fast_equals(*before) && after->resolved() && original->same_output(*rewritten),"Boolean range rewrite actually removes integral Cast with valid identity/binding");
                const auto expected=execute(before),actual=execute(after);check(expected->size()==actual->size(),"Boolean comparison cardinality");
                for(size_t row=0;row<4;++row)check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),
                    "Boolean comparison preserves native NULL/false/true and out-of-range semantics");
                size_t uses=0;after->foreach([&](const Expr &item){if(item->fast_equals(*column))++uses;});
                check(uses==size_t(op==1 && (threshold<0 || threshold>1)?0:1),"Boolean rewrite does not duplicate source evaluation");
                check(boolean_rule->apply(rewritten)->fast_equals(*rewritten),"Boolean rewrite converges");
            }
        const auto v=[&](int n){return d::Value::INTEGER(n).DefaultCastAs(target);};
        const d::Value missing(target);
        std::vector<std::vector<d::Value>> lists{{},{missing},{missing,missing},{v(0)},{v(1)},{v(0),v(1)},
            {v(-1),v(2)},{missing,v(2)},{v(-1),v(0),v(1),v(2)},{v(0),v(0),v(1)},{v(-128),v(127)}};
        const bool fp=target==d::LogicalType::FLOAT || target==d::LogicalType::DOUBLE;
        if(fp) {
            check(!f.compiler.is_lossless_boolean_integral_cast(conversion),"old integral Boolean qualification retains its original domain");
            const auto numeric=[&](double x){return d::Value::DOUBLE(x).DefaultCastAs(target);};
            lists.push_back({numeric(0.5)});lists.push_back({numeric(std::numeric_limits<double>::quiet_NaN()),numeric(std::numeric_limits<double>::infinity()),numeric(-std::numeric_limits<double>::infinity())});
            lists.push_back({missing,numeric(0.5),numeric(-0.0),numeric(1.0)});
            lists.push_back({numeric(-0.0),numeric(0.0),numeric(1.0),numeric(1.0)});
            for(double x:{-std::numeric_limits<double>::infinity(),-0.5,0.25,0.5,1.5,std::numeric_limits<double>::infinity(),
                    std::numeric_limits<double>::quiet_NaN(),-0.0,0.0,1.0}) for(int op=0;op<6;++op) for(bool reverse:{false,true}) {
                const Expr bound=literal(numeric(x));const Expr before=comparison(op,reverse?bound:Expr(conversion),reverse?Expr(conversion):bound);
                const auto original=project(before,local);const auto rewritten=boolean_rule->apply(original);const auto after=value(rewritten);
                check(!after->fast_equals(*before) && after->resolved() && original->same_output(*rewritten),"Boolean floating comparison actually rewrites with valid binding and output");
                const auto expected=execute(before),actual=execute(after);check(expected->size()==actual->size(),"Boolean floating comparison cardinality");
                for(size_t row=0;row<4;++row)check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),
                    "Boolean floating range rewrite retains NULL/fraction/NaN/Inf/signed zero semantics");
                check(boolean_rule->apply(rewritten)->fast_equals(*rewritten),"Boolean floating comparison converges");
            }
            const auto missing_order=project(comparison(0,conversion,literal(numeric(0.5))),local);
            check(planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean)->apply(missing_order)==missing_order,
                "Boolean floating comparison without native range proof remains unchanged");
            auto invalid_order=Rule::BooleanFloatingOrder::make(access,std::tuple<>{},
                [](e::PlanningOwnerAccess &,const std::tuple<> &,e::PlanningBorrow<const c::Cast>,e::PlanningBorrow<const c::Literal>)
                    -> std::optional<std::pair<int,int>> {return std::make_pair(-1,1);});
            const auto fresh=[&]{return project(comparison(0,conversion,literal(numeric(0.5))),local);};
            rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,invalid_order)->apply(fresh());},"invalid Boolean floating order proof");
        }
        const auto make_membership=[&](const std::vector<d::Value> &items,bool hashed,bool legacy) -> Expr {
            if(hashed)return f.compiler.bind_in_set(planning_node<c::InSet>(conversion,c::LiteralValueSet(items),legacy));
            c::Expression::Children values;for(const auto &item:items)values.push_back(literal(item));
            return f.compiler.bind_in(planning_node<c::In>(conversion,values,legacy));
        };
        for(size_t shape=0;shape<lists.size();++shape)for(bool hashed:{false,true})for(bool legacy:{false,true})for(bool negate:{false,true}) {
            const Expr membership=make_membership(lists[shape],hashed,legacy);
            const Expr before=negate?Expr(planning_node<c::Not>(membership)):membership;
            const auto original=project(before,local);const auto rewritten=boolean_rule->apply(original);const auto after=value(rewritten);
            check(original->same_output(*rewritten) && after->resolved(),"Boolean membership retains output identity and native binding");
            check(shape==0?after==before:!after->fast_equals(*before),"nonempty Boolean membership actually removes integral Cast");
            const Expr result=negate?planning_cast<const c::Not>(after)->child():after;
            if(shape==6 || shape==10)check(result->node_name()=="And","all out-of-range Boolean items retain NULL via falseIfNotNull");
            const auto expected=execute(before),actual=execute(after);check(expected->size()==actual->size(),"Boolean membership cardinality");
            for(size_t row=0;row<4;++row)check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),
                "Boolean IN/INSET/NOT preserves NULL/false/true, duplicates and legacy semantics");
            size_t uses=0;after->foreach([&](const Expr &item){if(item->fast_equals(*column))++uses;});
            check(uses==1,"Boolean membership retains a single static source evaluation site");
            check(boolean_rule->apply(rewritten)->fast_equals(*rewritten),"Boolean membership is stable");
        }
        for(bool hashed:{false,true}) {
            const auto original=project(make_membership({v(0),v(1)},hashed,false),local);
            check(endpoint_rule->apply(original)==original,"Boolean membership without qualification remains unchanged");
        }
        if(fp) for(bool hashed:{false,true}) {
            const auto missing_order=project(make_membership({missing},hashed,false),local);
            check(planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean)->apply(missing_order)==missing_order,
                "Boolean floating NULL-only membership still requires native range proof");
        }
        const auto null_plan=project(comparison(0,conversion,literal(d::Value(target))),local);
        check(boolean_rule->apply(null_plan)==null_plan,"Boolean cast versus NULL literal remains on original NULL path");
        const auto no_service=project(comparison(0,conversion,literal(d::Value::INTEGER(1).DefaultCastAs(target))),local);
        check(endpoint_rule->apply(no_service)==no_service,"missing Boolean qualification retains conservative plan");
        auto failed_boolean=Rule::BooleanQualification::make(access,std::tuple<>{},
            [](e::PlanningOwnerAccess &,const std::tuple<> &,e::PlanningBorrow<const c::Cast>) -> bool {throw std::runtime_error("boolean-proof-failure");});
        const auto fresh=project(comparison(0,conversion,literal(d::Value::INTEGER(1).DefaultCastAs(target))),local);
        rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,failed_boolean,boolean_order)->apply(fresh);},"boolean-proof-failure");
        for(bool hashed:{false,true}) {
            const auto input=project(make_membership({missing},hashed,false),local);
            rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,failed_boolean,boolean_order)->apply(input);},"boolean-proof-failure");
        }
        const auto nonliteral=project(f.compiler.bind_in(planning_node<c::In>(conversion,c::Expression::Children{
            cast(f,literal(d::Value::BOOLEAN(true)),target)})),local);
        check(boolean_rule->apply(nonliteral)==nonliteral,"Boolean membership retains nonliteral list items even if foldable");
    }
    {
        Fixture custom;auto column=attr("b",true,d::LogicalType::BOOLEAN);auto conversion=cast(custom,column,d::LogicalType::INTEGER);
        forbidden_bind_calls=0;d::CastFunctionSet::Get(*custom.connection.context).RegisterCastFunction(
            d::LogicalType::BOOLEAN,d::LogicalType::INTEGER,throwing_direct_bind);
        check(!custom.compiler.is_lossless_boolean_integral_cast(conversion) && forbidden_bind_calls==0,
            "Boolean qualification rejects custom Cast without invoking its unused bind callback");
    }
    auto decimal=Rule::DecimalLiteral::make(access,c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &,const NativeCapture &capture,e::PlanningBorrow<const c::Cast> conversion,e::PlanningBorrow<const c::Literal> literal)
            -> std::optional<d::Value> {return compiler_for(capture).unwrap_decimal_literal(conversion,literal);});
    auto decimal_qualification=Rule::DecimalQualification::make(access,c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &,const NativeCapture &capture,e::PlanningBorrow<const c::Cast> conversion) {
            return compiler_for(capture).is_lossless_decimal_widening(conversion) || compiler_for(capture).is_lossless_integral_decimal_cast(conversion);
        });
    auto decimal_rule=planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_order,decimal,decimal_qualification);
    auto decimal_rounding=Rule::RoundedDecimal::make(access,c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &,const NativeCapture &capture,e::PlanningBorrow<const c::Cast> conversion,e::PlanningBorrow<const c::Literal> literal)
            -> std::optional<std::pair<d::Value,int>> {return compiler_for(capture).rounded_decimal_literal(conversion,literal);});
    auto rounded_decimal_rule=planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_order,decimal,decimal_qualification,decimal_rounding);
    const std::vector<std::pair<d::LogicalType,d::LogicalType>> decimal_pairs{
        {d::LogicalType::DECIMAL(4,1),d::LogicalType::DECIMAL(8,2)},
        {d::LogicalType::DECIMAL(9,2),d::LogicalType::DECIMAL(18,4)},
        {d::LogicalType::DECIMAL(18,4),d::LogicalType::DECIMAL(38,8)}};
    for(size_t index=0;index<decimal_pairs.size();++index) {
        const auto &pair=decimal_pairs[index];auto column=attr("decimal",true,pair.first);auto local=planning_node<c::LocalRelation>(Attrs{column});
        auto conversion=cast(f,column,pair.second);
        check(conversion->throwable() && conversion->native_binding()->can_throw,"Decimal cast retains conservative global throwable metadata");
        std::vector<d::Value> rows{d::Value(pair.first),d::Value("-99.9").DefaultCastAs(pair.first),
            d::Value("-1.2").DefaultCastAs(pair.first),d::Value("0").DefaultCastAs(pair.first),d::Value("1.2").DefaultCastAs(pair.first),d::Value("99.9").DefaultCastAs(pair.first)};
        for(const char *text:{"-1.3","1.3","-1.23","1.23","-1.24","1.24","-1.2345","1.2345","-1.2346","1.2346","-0.1","0.1","-0.01","0.01","-0.0001","0.0001"})
            rows.push_back(d::Value(text).DefaultCastAs(pair.first));
        d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{pair.first});
        for(size_t row=0;row<rows.size();++row)input.SetValue(0,row,rows[row]);input.SetChildCardinality(rows.size());
        const auto execute=[&](const Expr &expression) {
            lemo::CatalystExpressionCompiler compiler(f.connection,c::AttributeSeq({column}));auto native=compiler.compile(expression);
            auto output=d::make_uniq<d::DataChunk>();output->Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::BOOLEAN});
            f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*native);executor.Execute(input,*output);});return output;
        };
        for(const char *text:{"-99.9","-1.2","0","1.2","99.9"})for(int op=0;op<6;++op)for(bool reverse:{false,true}) {
            const Expr bound=literal(d::Value(text).DefaultCastAs(pair.second));
            const Expr before=comparison(op,reverse?bound:Expr(conversion),reverse?Expr(conversion):bound);
            const auto original=project(before,local);const auto rewritten=decimal_rule->apply(original);const auto after=value(rewritten);
            check(!after->fast_equals(*before) && after->resolved() && original->same_output(*rewritten),"Decimal exact roundtrip actually removes only the widening Cast");
            const auto expected=execute(before),actual=execute(after);check(expected->size()==actual->size(),"Decimal comparison cardinality");
            for(size_t row=0;row<rows.size();++row)check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),"Decimal rewrite retains native precision/NULL and comparison direction");
            check(decimal_rule->apply(rewritten)->fast_equals(*rewritten) && conversion->throwable(),"Decimal rewrite converges without modifying global throwable");
        }
        const std::vector<std::string> rounded_values{"1.23","1.234","1.23456"};
        const std::vector<std::string> overflow_values{"999999.99","9999999999.0000","999999999999999999.00000000"};
        for(const auto &text:std::vector<std::string>{rounded_values[index],overflow_values[index]}) {
            const auto original=project(comparison(0,conversion,literal(d::Value(text).DefaultCastAs(pair.second))),local);
            check(decimal_rule->apply(original)==original,"nonexact or overflowing Decimal constant retains original expression");
        }
        const auto typed=[&](const char *text){return d::Value(text).DefaultCastAs(pair.second);};
        const d::Value missing(pair.second);
        const auto nonexact=d::Value(rounded_values[index]).DefaultCastAs(pair.second);
        const auto overflow=d::Value(overflow_values[index]).DefaultCastAs(pair.second);
        const std::vector<std::vector<d::Value>> lists{{},{missing},{missing,missing},{typed("0"),typed("1.2"),typed("1.2")},
            {nonexact},{overflow},{nonexact,overflow},{missing,nonexact,overflow},{missing,typed("-1.2"),nonexact,overflow}};
        const auto membership=[&](const std::vector<d::Value> &items,bool hashed,bool legacy) -> Expr {
            if(hashed)return f.compiler.bind_in_set(planning_node<c::InSet>(conversion,c::LiteralValueSet(items),legacy));
            c::Expression::Children values;for(const auto &item:items)values.push_back(literal(item));
            return f.compiler.bind_in(planning_node<c::In>(conversion,values,legacy));
        };
        for(size_t shape=0;shape<lists.size();++shape)for(bool hashed:{false,true})for(bool legacy:{false,true})for(bool negate:{false,true}) {
            const Expr member=membership(lists[shape],hashed,legacy);const Expr before=negate?Expr(planning_node<c::Not>(member)):member;
            const auto original=project(before,local);const auto rewritten=decimal_rule->apply(original);const auto after=value(rewritten);
            check(shape==0?after==before:!after->fast_equals(*before),"only nonempty qualified Decimal membership unwraps");
            check(after->resolved() && original->same_output(*rewritten),"Decimal membership binding and output identity");
            const Expr result=negate?planning_cast<const c::Not>(after)->child():after;
            if(shape>=4 && shape<=6)check(result->node_name()=="And","all nonrepresentable Decimal items retain falseIfNotNull");
            size_t uses=0;after->foreach([&](const Expr &node){if(node->fast_equals(*column))++uses;});
            check(uses==1,"Decimal membership does not duplicate input evaluation");
            const auto expected=execute(before),actual=execute(after);check(expected->size()==actual->size(),"Decimal membership cardinality");
            for(size_t row=0;row<rows.size();++row)check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),"Decimal IN/INSET/NOT retain native NULL, precision, duplicate and legacy results");
            check(decimal_rule->apply(rewritten)->fast_equals(*rewritten),"Decimal membership converges");
        }
        for(bool hashed:{false,true}) {
            const auto original=project(membership({missing},hashed,false),local);
            check(planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_order,decimal)->apply(original)==original,
                "NULL-only Decimal membership requires separate lossless column qualification");
            auto failed_qualification=Rule::DecimalQualification::make(access,std::tuple<>{},
                [](e::PlanningOwnerAccess &,const std::tuple<> &,e::PlanningBorrow<const c::Cast>)->bool{throw std::runtime_error("decimal-column-proof-failure");});
            const auto fresh=project(membership({typed("1.2")},hashed,false),local);
            rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_order,decimal,failed_qualification)->apply(fresh);},"decimal-column-proof-failure");
        }
        const std::vector<std::vector<std::string>> thresholds{
            {"1.23","1.26","-1.23","-1.26","0.05","-0.05","99.94","-99.94"},
            {"1.234","1.236","-1.234","-1.236","0.005","-0.005","99.994","-99.994"},
            {"1.23454","1.23456","-1.23454","-1.23456","0.00005","-0.00005","99.99994","-99.99994"}};
        for(const auto &text:thresholds[index])for(int op=0;op<6;++op)for(bool reverse:{false,true}) {
            const Expr bound=literal(d::Value(text).DefaultCastAs(pair.second));
            const Expr before=comparison(op,reverse?bound:Expr(conversion),reverse?Expr(conversion):bound);
            const auto original=project(before,local);const auto rewritten=rounded_decimal_rule->apply(original);const auto after=value(rewritten);
            check(!after->fast_equals(*before) && after->resolved() && original->same_output(*rewritten),"nonexact Decimal threshold actually adjusts comparison");
            const auto expected=execute(before),actual=execute(after);check(expected->size()==actual->size(),"rounded Decimal cardinality");
            for(size_t row=0;row<rows.size();++row)check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),"Decimal rounding preserves native NULL/positive/negative comparisons in both directions");
            check(rounded_decimal_rule->apply(rewritten)->fast_equals(*rewritten),"rounded Decimal comparison converges");
        }
        const auto overflow_input=project(comparison(0,conversion,literal(overflow)),local);
        check(rounded_decimal_rule->apply(overflow_input)==overflow_input,"Decimal constant narrowing overflow preserves original Cast comparison");
        const auto make_nonexact=[&]{return project(comparison(0,conversion,literal(nonexact)),local);};
        for(int failure=0;failure<3;++failure) {
            auto invalid=Rule::RoundedDecimal::make(access,failure,
                [](e::PlanningOwnerAccess &,const int &failure,e::PlanningBorrow<const c::Cast> conversion,e::PlanningBorrow<const c::Literal>)
                    -> std::optional<std::pair<d::Value,int>> {
                    if(failure==2)throw std::runtime_error("decimal-rounding-failure");
                    return std::make_pair(failure==0?d::Value(conversion->child()->data_type()):d::Value::BIGINT(1),failure==0?0:1);
                });
            rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_order,decimal,decimal_qualification,invalid)->apply(make_nonexact());},
                failure==0?"invalid Decimal rounding direction":failure==1?"incompatible Decimal literal proof":"decimal-rounding-failure");
        }
        const auto null_input=project(comparison(0,conversion,literal(d::Value(pair.second))),local);
        check(decimal_rule->apply(null_input)==null_input,"Decimal NULL literal stays on original path");
        const auto no_service=project(comparison(0,conversion,literal(d::Value("1.2").DefaultCastAs(pair.second))),local);
        check(boolean_rule->apply(no_service)==no_service,"missing Decimal qualification preserves conservative plan");
    }
    {
        const auto source_type=d::LogicalType::DECIMAL(4,1),target_type=d::LogicalType::DECIMAL(8,2);
        auto column=attr("d",true,source_type);auto local=planning_node<c::LocalRelation>(Attrs{column});
        const auto make_input=[&]{return project(comparison(0,cast(f,column,target_type),literal(d::Value("1.2").DefaultCastAs(target_type))),local);};
        auto bad=Rule::DecimalLiteral::make(access,std::tuple<>{},
            [](e::PlanningOwnerAccess &,const std::tuple<> &,e::PlanningBorrow<const c::Cast>,e::PlanningBorrow<const c::Literal>) -> std::optional<d::Value> {return d::Value::BIGINT(1);});
        rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_order,bad)->apply(make_input());},"incompatible Decimal literal proof");
        auto failed=Rule::DecimalLiteral::make(access,std::tuple<>{},
            [](e::PlanningOwnerAccess &,const std::tuple<> &,e::PlanningBorrow<const c::Cast>,e::PlanningBorrow<const c::Literal>) -> std::optional<d::Value> {throw std::runtime_error("decimal-proof-failure");});
        rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_order,failed)->apply(make_input());},"decimal-proof-failure");
        auto text=attr("text",true,d::LogicalType::VARCHAR);auto bad_source=cast(f,text,source_type);
        const auto bad_input=project(comparison(0,cast(f,bad_source,target_type),literal(d::Value("1.2").DefaultCastAs(target_type))),planning_node<c::LocalRelation>(Attrs{text}));
        check(bad_source->throwable() && !bad_source->foldable() &&
            planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_order,failed)->apply(bad_input)==bad_input,
            "Decimal adaptation never bypasses source error gate or calls proof for a throwing input");
        const auto sample=planning_cast<const c::BinaryComparison>(value(make_input()));
        auto facts=*sample->native_binding();facts.can_throw=true;
        const auto operator_error=project(sample->with_native_binding(facts),local);
        check(planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_order,failed)->apply(operator_error)==operator_error,
            "Decimal adaptation retains independent comparison-operator throwable fact");
        for(const auto &target:std::vector<d::LogicalType>{d::LogicalType::DECIMAL(4,0),d::LogicalType::DECIMAL(3,1)}) {
            const auto input=project(comparison(0,cast(f,column,target),literal(d::Value("1").DefaultCastAs(target))),local);
            check(decimal_rule->apply(input)==input,"scale or integer-capacity narrowing does not qualify as Decimal widening");
        }
        const auto try_input=project(comparison(0,cast(f,column,target_type,c::CastMode::Try),literal(d::Value("1.2").DefaultCastAs(target_type))),local);
        check(decimal_rule->apply(try_input)==try_input,"Decimal TRY_CAST remains outside native widening candidate");
        for(bool reverse:{false,true}) {
            Fixture custom;auto conversion=cast(custom,column,target_type);forbidden_bind_calls=0;
            d::CastFunctionSet::Get(*custom.connection.context).RegisterCastFunction(reverse?target_type:source_type,reverse?source_type:target_type,throwing_direct_bind);
            check(!custom.compiler.unwrap_decimal_literal(conversion,planning_node<c::Literal>(d::Value("1.2").DefaultCastAs(target_type))) && forbidden_bind_calls==0,
                "Decimal proof rejects either custom edge before unused bind callback");
        }
    }
    auto boolean_numeric_order=Rule::BooleanFloatingOrder::make(access,c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &,const NativeCapture &capture,e::PlanningBorrow<const c::Cast> conversion,e::PlanningBorrow<const c::Literal> literal)
            -> std::optional<std::pair<int,int>> {return compiler_for(capture).boolean_numeric_literal_order(conversion,literal);});
    auto boolean_decimal_rule=planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_numeric_order,decimal,decimal_qualification,decimal_rounding);
    for(const auto &target:std::vector<d::LogicalType>{d::LogicalType::DECIMAL(4,2),d::LogicalType::DECIMAL(4,4),d::LogicalType::DECIMAL(18,18),d::LogicalType::DECIMAL(38,38),d::LogicalType::DECIMAL(38,4)}) {
        auto column=attr("boolean_decimal",true,d::LogicalType::BOOLEAN);auto local=planning_node<c::LocalRelation>(Attrs{column});auto conversion=cast(f,column,target);
        check(conversion->throwable() && f.compiler.is_lossless_boolean_numeric_cast(conversion),"Boolean Decimal proves actual two-value mapping without changing global throwable");
        lemo::CatalystExpressionCompiler compiler(f.connection,c::AttributeSeq({column}));
        const auto low=compiler.evaluate_constant(cast(f,literal(d::Value::BOOLEAN(false)),target));
        const auto high=compiler.evaluate_constant(cast(f,literal(d::Value::BOOLEAN(true)),target));
        check(!low.IsNull() && !high.IsNull() && low!=high,"native Boolean Decimal endpoints are distinct");
        d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::BOOLEAN});
        input.SetValue(0,0,d::Value(d::LogicalType::BOOLEAN));input.SetValue(0,1,d::Value::BOOLEAN(false));input.SetValue(0,2,d::Value::BOOLEAN(true));input.SetChildCardinality(3);
        const auto execute=[&](const Expr &expression) {
            auto native=compiler.compile(expression);auto output=d::make_uniq<d::DataChunk>();output->Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::BOOLEAN});
            f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*native);executor.Execute(input,*output);});return output;
        };
        const auto half=d::Value("0.5").DefaultCastAs(target);const auto negative=d::Value("-0.5").DefaultCastAs(target);
        for(const auto &constant:std::vector<d::Value>{low,high,half,negative,d::Value(target)})for(int op=0;op<6;++op)for(bool reverse:{false,true}) {
            const Expr bound=literal(constant),before=comparison(op,reverse?bound:Expr(conversion),reverse?Expr(conversion):bound);
            const auto original=project(before,local);const auto rewritten=boolean_decimal_rule->apply(original);const auto after=value(rewritten);
            check(constant.IsNull()?after==before:!after->fast_equals(*before),"Boolean Decimal uses actual endpoints and retains NULL literal");
            const auto expected=execute(before),actual=execute(after);check(expected->size()==actual->size() && after->resolved() && original->same_output(*rewritten),"Boolean Decimal comparison metadata");
            for(size_t row=0;row<3;++row)check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),"Boolean Decimal comparison preserves actual native p=s mapping");
        }
        const std::vector<std::vector<d::Value>> lists{{},{d::Value(target)},{low,high,high},{half},{negative},{d::Value(target),half,low,high}};
        for(const auto &items:lists)for(bool hashed:{false,true})for(bool legacy:{false,true})for(bool negate:{false,true}) {
            Expr membership;
            if(hashed)membership=f.compiler.bind_in_set(planning_node<c::InSet>(conversion,c::LiteralValueSet(items),legacy));
            else {c::Expression::Children values;for(const auto &item:items)values.push_back(literal(item));membership=f.compiler.bind_in(planning_node<c::In>(conversion,values,legacy));}
            const Expr before=negate?Expr(planning_node<c::Not>(membership)):membership;
            const auto original=project(before,local);const auto rewritten=boolean_decimal_rule->apply(original);const auto after=value(rewritten);
            check(items.empty()?after==before:!after->fast_equals(*before),"nonempty Boolean Decimal membership actually rewrites");
            const auto expected=execute(before),actual=execute(after);check(expected->size()==actual->size() && after->resolved() && original->same_output(*rewritten),"Boolean Decimal membership metadata");
            for(size_t row=0;row<3;++row)check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),"Boolean Decimal IN/INSET/NOT preserves actual native endpoints");
            size_t uses=0;after->foreach([&](const Expr &item){if(item->fast_equals(*column))++uses;});check(uses==1,"Boolean Decimal membership retains one source use");
            check(boolean_decimal_rule->apply(rewritten)->fast_equals(*rewritten),"Boolean Decimal membership converges");
        }
        const auto original=project(comparison(0,conversion,literal(high)),local);
        check(endpoint_rule->apply(original)==original,"Boolean Decimal without optional proof retains original");
    }
    for(size_t index=0;index<types.size();++index) {
        const auto target=d::LogicalType::DECIMAL(index==0?5:index==1?7:index==2?12:22,2);
        auto column=attr("integral_decimal",true,types[index]);auto local=planning_node<c::LocalRelation>(Attrs{column});auto conversion=cast(f,column,target);
        check(f.compiler.is_lossless_integral_decimal_cast(conversion) && conversion->throwable(),"integral Decimal edge independently qualifies without changing throwable");
        const std::vector<int64_t> lows{-128,-32768,std::numeric_limits<int32_t>::min(),std::numeric_limits<int64_t>::min()};
        const std::vector<int64_t> highs{127,32767,std::numeric_limits<int32_t>::max(),std::numeric_limits<int64_t>::max()};
        std::vector<d::Value> rows{d::Value(types[index]),d::Value::BIGINT(lows[index]).DefaultCastAs(types[index]),
            d::Value::INTEGER(-1).DefaultCastAs(types[index]),d::Value::INTEGER(0).DefaultCastAs(types[index]),d::Value::INTEGER(1).DefaultCastAs(types[index]),d::Value::BIGINT(highs[index]).DefaultCastAs(types[index])};
        d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{types[index]});
        for(size_t row=0;row<rows.size();++row)input.SetValue(0,row,rows[row]);input.SetChildCardinality(rows.size());
        const auto execute=[&](const Expr &expression){
            lemo::CatalystExpressionCompiler compiler(f.connection,c::AttributeSeq({column}));auto native=compiler.compile(expression);
            auto output=d::make_uniq<d::DataChunk>();output->Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::BOOLEAN});
            f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*native);executor.Execute(input,*output);});return output;
        };
        for(const auto &row:rows)for(int op=0;op<6;++op)for(bool reverse:{false,true}) {
            const Expr bound=literal(row.DefaultCastAs(target));const Expr before=comparison(op,reverse?bound:Expr(conversion),reverse?Expr(conversion):bound);
            const auto original=project(before,local);const auto rewritten=decimal_rule->apply(original);const auto after=value(rewritten);
            check(row.IsNull()?after==before:!after->fast_equals(*before),"integral Decimal exact-only rewrite and NULL literal boundary");
            const auto expected=execute(before),actual=execute(after);check(expected->size()==actual->size() && after->resolved() && original->same_output(*rewritten),"integral Decimal metadata");
            for(size_t n=0;n<rows.size();++n)check(d::Value::NotDistinctFrom(expected->GetValue(0,n),actual->GetValue(0,n)),"integral Decimal preserves NULL and full signed-range comparisons");
            check(decimal_rule->apply(rewritten)->fast_equals(*rewritten),"integral Decimal exact rewrite converges");
        }
        for(const char *text:{"0.5","-0.5"}) {
            const auto original=project(comparison(0,conversion,literal(d::Value(text).DefaultCastAs(target))),local);
            check(rounded_decimal_rule->apply(original)==original,"integral Decimal nonexact constants do not enter Decimal-source rounding slice");
        }
        const auto overflow=d::Value(index==0?"128":index==1?"32768":index==2?"2147483648":"9223372036854775808").DefaultCastAs(target);
        const auto overflow_plan=project(comparison(0,conversion,literal(overflow)),local);
        check(decimal_rule->apply(overflow_plan)==overflow_plan,"integral Decimal inverse overflow preserves original comparison");
        const auto nonexact=d::Value("0.5").DefaultCastAs(target);
        const auto valid=d::Value::INTEGER(1).DefaultCastAs(target);
        const d::Value missing(target);
        const std::vector<std::vector<d::Value>> lists{{},{missing},{missing,missing},{valid,valid},{nonexact},{overflow},
            {nonexact,overflow},{missing,nonexact,overflow},{missing,valid,nonexact,overflow},
            {d::Value::BIGINT(lows[index]).DefaultCastAs(target),d::Value::BIGINT(highs[index]).DefaultCastAs(target)}};
        const auto membership=[&](const std::vector<d::Value> &items,bool hashed,bool legacy)->Expr {
            if(hashed)return f.compiler.bind_in_set(planning_node<c::InSet>(conversion,c::LiteralValueSet(items),legacy));
            c::Expression::Children values;for(const auto &item:items)values.push_back(literal(item));
            return f.compiler.bind_in(planning_node<c::In>(conversion,values,legacy));
        };
        for(size_t shape=0;shape<lists.size();++shape)for(bool hashed:{false,true})for(bool legacy:{false,true})for(bool negate:{false,true}) {
            const Expr member=membership(lists[shape],hashed,legacy),before=negate?Expr(planning_node<c::Not>(member)):member;
            const auto original=project(before,local);const auto rewritten=decimal_rule->apply(original);const auto after=value(rewritten);
            check(shape==0?after==before:!after->fast_equals(*before),"qualified nonempty integral Decimal membership actually unwraps");
            check(after->resolved() && original->same_output(*rewritten),"integral Decimal membership binding and identity");
            const Expr result=negate?planning_cast<const c::Not>(after)->child():after;
            if(shape>=4 && shape<=6)check(result->node_name()=="And","noninteger and overflow items use falseIfNotNull after qualification");
            size_t uses=0;after->foreach([&](const Expr &item){if(item->fast_equals(*column))++uses;});check(uses==1,"integral Decimal membership retains one source use");
            const auto expected=execute(before),actual=execute(after);check(expected->size()==actual->size(),"integral Decimal membership cardinality");
            for(size_t row=0;row<rows.size();++row)check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),
                "integral Decimal IN/INSET/NOT preserves full-range native NULL/duplicate/legacy semantics");
            check(decimal_rule->apply(rewritten)->fast_equals(*rewritten),"integral Decimal membership converges");
        }
        auto false_qualification=Rule::DecimalQualification::make(access,std::tuple<>{},
            [](e::PlanningOwnerAccess &,const std::tuple<> &,e::PlanningBorrow<const c::Cast>){return false;});
        auto failing_literal=Rule::DecimalLiteral::make(access,std::tuple<>{},
            [](e::PlanningOwnerAccess &,const std::tuple<> &,e::PlanningBorrow<const c::Cast>,e::PlanningBorrow<const c::Literal>)->std::optional<d::Value>{throw std::runtime_error("integral-decimal-literal-error");});
        for(bool hashed:{false,true}) {
            const auto no_service=project(membership({missing},hashed,false),local);
            check(planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_order,decimal)->apply(no_service)==no_service,
                "integral Decimal NULL-only membership requires separate column qualification");
            const auto rejected=project(membership({valid},hashed,false),local);
            check(planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_order,failing_literal,false_qualification)->apply(rejected)==rejected,
                "unqualified column cannot call constant proof or discard items");
            const auto bad=project(membership({valid},hashed,false),local);
            rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_order,failing_literal,decimal_qualification)->apply(bad);},"integral-decimal-literal-error");
            const auto only_null=project(membership({missing},hashed,false),local);
            check(value(planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,endpoint,boolean,boolean_order,failing_literal,decimal_qualification)->apply(only_null))->resolved(),
                "qualified NULL-only list does not invoke nonnull literal proof");
        }
        const auto narrow=d::LogicalType::DECIMAL(index==0?2:index==1?4:index==2?9:18,0);
        const auto rejected=project(comparison(0,cast(f,column,narrow),literal(d::Value("1").DefaultCastAs(narrow))),local);
        check(decimal_rule->apply(rejected)==rejected,"Decimal target without full signed-range capacity is not qualified");
    }
    const std::vector<std::pair<d::LogicalType,d::LogicalType>> pairs{
        {d::LogicalType::TINYINT,d::LogicalType::FLOAT},{d::LogicalType::SMALLINT,d::LogicalType::FLOAT},
        {d::LogicalType::TINYINT,d::LogicalType::DOUBLE},{d::LogicalType::SMALLINT,d::LogicalType::DOUBLE},
        {d::LogicalType::INTEGER,d::LogicalType::DOUBLE},{d::LogicalType::FLOAT,d::LogicalType::DOUBLE}};
    for(const auto &pair:pairs) {
        const bool real=pair.first==d::LogicalType::FLOAT;
        auto column=attr("fp",true,pair.first);auto local=planning_node<c::LocalRelation>(Attrs{column});
        auto conversion=cast(f,column,pair.second);
        check(!conversion->native_binding()->safe_numeric_widening,"floating qualification does not broaden generic SimplifyCasts widening fact");
        std::vector<d::Value> rows{d::Value(pair.first),d::Value::INTEGER(-1).DefaultCastAs(pair.first),
            d::Value::INTEGER(0).DefaultCastAs(pair.first),d::Value::INTEGER(1).DefaultCastAs(pair.first),d::Value::INTEGER(2).DefaultCastAs(pair.first),d::Value::INTEGER(-2).DefaultCastAs(pair.first)};
        if(real) for(float v:{-0.0f,1.5f,std::numeric_limits<float>::quiet_NaN(),std::numeric_limits<float>::infinity(),
                -std::numeric_limits<float>::infinity(),std::numeric_limits<float>::max(),-std::numeric_limits<float>::max(),std::numeric_limits<float>::denorm_min()})
            rows.push_back(d::Value::FLOAT(v));
        else {
            const int64_t hi=pair.first==d::LogicalType::TINYINT?127:pair.first==d::LogicalType::SMALLINT?32767:std::numeric_limits<int32_t>::max();
            rows.push_back(d::Value::BIGINT(hi).DefaultCastAs(pair.first));
            rows.push_back(d::Value::BIGINT(-hi-1).DefaultCastAs(pair.first));
        }
        d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{pair.first});
        for(size_t row=0;row<rows.size();++row) input.SetValue(0,row,rows[row]);input.SetChildCardinality(rows.size());
        const auto execute=[&](const Expr &expression) {
            lemo::CatalystExpressionCompiler compiler(f.connection,c::AttributeSeq({column}));auto native=compiler.compile(expression);
            auto output=d::make_uniq<d::DataChunk>();output->Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::BOOLEAN});
            f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*native);executor.Execute(input,*output);});return output;
        };
        const std::vector<double> constants{0.0,-0.0,1.0,-1.0,1.5,0.1,std::numeric_limits<double>::quiet_NaN(),
            std::numeric_limits<double>::infinity(),-std::numeric_limits<double>::infinity(),double(std::numeric_limits<float>::max())};
        for(size_t cidx=0;cidx<constants.size();++cidx) for(int op=0;op<6;++op) for(bool reversed:{false,true}) {
            const Expr bound=literal(d::Value::DOUBLE(constants[cidx]).DefaultCastAs(pair.second));
            const Expr before=comparison(op,reversed?bound:Expr(conversion),reversed?Expr(conversion):bound);
            const auto original=project(before,local);const auto rewritten=floating_rule->apply(original);const auto after=value(rewritten);
            const bool exact=real?cidx!=5:cidx<4;
            check(exact?!after->fast_equals(*before):after==before,"only exact roundtrip floating constants unwrap");
            check(original->same_output(*rewritten) && after->resolved(),"floating comparison retains output identity and binding");
            const auto expected=execute(before),actual=execute(after);
            check(expected->size()==actual->size(),"floating comparison retains native cardinality");
            for(size_t row=0;row<rows.size();++row) check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),
                "floating widening retains native comparison NULL/NaN/infinity/zero and boundary values");
        }
        for(double threshold:{0.1,-0.1,0.6,-0.6,1.4,-1.4,1.6,-1.6}) for(int op=0;op<6;++op) for(bool reverse:{false,true}) {
            const Expr bound=literal(d::Value::DOUBLE(threshold).DefaultCastAs(pair.second));
            const Expr before=comparison(op,reverse?bound:Expr(conversion),reverse?Expr(conversion):bound);
            const auto original=project(before,local);const auto rewritten=rounded_rule->apply(original);const auto after=value(rewritten);
            check(!after->fast_equals(*before) && original->same_output(*rewritten) && after->resolved(),
                "finite nonexact constants adjust comparison with valid output and binding");
            const auto expected=execute(before),actual=execute(after);
            check(expected->size()==actual->size(),"rounded comparison retains cardinality");
            for(size_t row=0;row<rows.size();++row) check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),
                "rounding adjustment preserves native NULL, NaN and signed threshold comparisons in both directions");
            check(rounded_rule->apply(rewritten)->fast_equals(*rewritten),"rounded comparison is stable");
        }
        if(pair.second==d::LogicalType::DOUBLE) {
            const Expr before=comparison(2,conversion,literal(d::Value::DOUBLE(std::numeric_limits<double>::max())));
            const auto original=project(before,local);
            check(rounded_rule->apply(original)==original,"failed finite narrowing retains original comparison");
        }
        if(real) {
            const std::vector<double> bounds{std::numeric_limits<double>::quiet_NaN(),-std::numeric_limits<double>::infinity(),
                std::numeric_limits<double>::infinity(),double(std::numeric_limits<float>::max()),-double(std::numeric_limits<float>::max())};
            const std::vector<std::string> min_shapes{"EqualTo","EqualNullSafe","And","EqualTo","Not","Or"};
            const std::vector<std::string> max_shapes{"EqualTo","EqualNullSafe","Not","Or","And","EqualTo"};
            const std::vector<int> swap{0,1,4,5,2,3};
            for(size_t bound=0;bound<bounds.size();++bound) for(int op=0;op<6;++op) for(bool reverse:{false,true}) {
                const Expr constant=literal(d::Value::DOUBLE(bounds[bound]));
                const Expr before=comparison(op,reverse?constant:Expr(conversion),reverse?Expr(conversion):constant);
                const auto original=project(before,local);const auto rewritten=endpoint_rule->apply(original);const auto after=value(rewritten);
                if(bound<2)check(after->node_name()==(bound==0?max_shapes[reverse?swap[op]:op]:min_shapes[reverse?swap[op]:op]),
                    "NaN and negative infinity use fixed Spark endpoint shapes in both directions");
                else check(after->node_name()==before->node_name(),"positive infinity and finite maxima are not full-domain endpoints");
                const auto expected=execute(before),actual=execute(after);
                check(expected->size()==actual->size() && original->same_output(*rewritten) && after->resolved(),"endpoint rewrite retains cardinality/output/binding");
                for(size_t row=0;row<rows.size();++row)check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),
                    "endpoint rewrite preserves native NULL, NaN, infinity and finite values");
                check(endpoint_rule->apply(rewritten)->fast_equals(*rewritten),"floating endpoint rewrite converges");
            }
            const auto make_nan=[&]{return project(comparison(2,conversion,literal(d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()))),local);};
            auto invalid_endpoint=Rule::FloatingEndpoint::make(access,std::tuple<>{},
                [](e::PlanningOwnerAccess &,const std::tuple<> &,e::PlanningBorrow<const c::Cast>,e::PlanningBorrow<const c::Literal>){return 2;});
            rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,invalid_endpoint)->apply(make_nan());},"invalid floating endpoint proof");
            auto failed_endpoint=Rule::FloatingEndpoint::make(access,std::tuple<>{},
                [](e::PlanningOwnerAccess &,const std::tuple<> &,e::PlanningBorrow<const c::Cast>,e::PlanningBorrow<const c::Literal>) -> int {throw std::runtime_error("endpoint-proof-failure");});
            rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,rounded,failed_endpoint)->apply(make_nan());},"endpoint-proof-failure");
            const auto huge=project(comparison(2,conversion,literal(d::Value::DOUBLE(std::numeric_limits<double>::max()))),local);
            check(endpoint_rule->apply(huge)==huge,"finite overflow constant is retained when native narrowing fails");
        }
        const auto target=[&](double v) {return d::Value::DOUBLE(v).DefaultCastAs(pair.second);};
        const d::Value missing(pair.second);
        const std::vector<std::vector<d::Value>> lists{{},{missing},
            {target(0.0),target(-0.0),target(1.0),target(1.0)},
            {target(1.0),target(0.1),target(std::numeric_limits<double>::quiet_NaN())},
            {target(0.1)}, {target(std::numeric_limits<double>::quiet_NaN())},
            {target(std::numeric_limits<double>::infinity()),target(-std::numeric_limits<double>::infinity())},
            {missing,target(0.1)},
            {missing,target(std::numeric_limits<double>::quiet_NaN()),target(1.5),target(0.1)},
            {target(double(std::numeric_limits<float>::max())),target(0.1)},
            {target(double(std::numeric_limits<float>::denorm_min()))}};
        for(size_t shape=0;shape<lists.size();++shape) for(bool legacy:{false,true}) for(bool hashed:{false,true}) {
            Expr membership;
            if(hashed) membership=f.compiler.bind_in_set(planning_node<c::InSet>(conversion,c::LiteralValueSet(lists[shape]),legacy));
            else {
                c::Expression::Children items;for(const auto &v:lists[shape])items.push_back(literal(v));
                membership=f.compiler.bind_in(planning_node<c::In>(conversion,items,legacy));
            }
            for(bool negate:{false,true}) {
                const Expr before=negate?Expr(planning_node<c::Not>(membership)):membership;
                const auto original=project(before,local);const auto rewritten=floating_rule->apply(original);const auto after=value(rewritten);
                check(original->same_output(*rewritten) && after->resolved(),"floating membership preserves valid bindings and output identity");
                check(shape==0?after==before:!after->fast_equals(*before),"only nonempty qualified floating memberships unwrap");
                const Expr result=negate?planning_cast<const c::Not>(after)->child():after;
                if(shape==4 || (!real && (shape==5 || shape==6 || shape==9 || shape==10)))
                    check(result->node_name()=="And","all unrepresentable floating items retain falseIfNotNull instead of constant false");
                size_t uses=0;after->foreach([&](const Expr &item){if(item->fast_equals(*column))++uses;});
                check(uses==1,"floating IN/INSET/NOT retains one static source evaluation site");
                const auto expected=execute(before),actual=execute(after);
                check(expected->size()==actual->size(),"floating membership retains native cardinality");
                for(size_t row=0;row<rows.size();++row) check(d::Value::NotDistinctFrom(expected->GetValue(0,row),actual->GetValue(0,row)),
                    "floating membership preserves native NULL/NaN/infinity/signed-zero and duplicate semantics");
                check(floating_rule->apply(rewritten)->fast_equals(*rewritten),"floating membership fixed point remains stable");
            }
        }
    }
    for(const auto &pair:std::vector<std::pair<d::LogicalType,d::LogicalType>>{
            {d::LogicalType::INTEGER,d::LogicalType::FLOAT},{d::LogicalType::BIGINT,d::LogicalType::FLOAT},{d::LogicalType::BIGINT,d::LogicalType::DOUBLE}}) {
        auto column=attr("lossy",true,pair.first);auto original=project(comparison(0,cast(f,column,pair.second),literal(d::Value::INTEGER(1).DefaultCastAs(pair.second))),
            planning_node<c::LocalRelation>(Attrs{column}));
        check(floating_rule->apply(original)==original,"lossy integer to floating column conversion never unwraps even for an exact constant");
        for(bool hashed:{false,true}) for(bool null_only:{false,true}) {
            const d::Value item=null_only?d::Value(pair.second):d::Value::INTEGER(1).DefaultCastAs(pair.second);
            const auto conversion=cast(f,column,pair.second);
            const Expr membership=hashed?Expr(f.compiler.bind_in_set(planning_node<c::InSet>(conversion,c::LiteralValueSet({item})))):
                Expr(f.compiler.bind_in(planning_node<c::In>(conversion,c::Expression::Children{literal(item)})));
            const auto input=project(membership,planning_node<c::LocalRelation>(Attrs{column}));
            check(floating_rule->apply(input)==input,"lossy column domain retains entire membership even for NULL-only or exact-looking items");
        }
    }
    for(bool reverse:{false,true}) {
        Fixture custom;auto column=attr("custom",true,d::LogicalType::SMALLINT);auto conversion=cast(custom,column,d::LogicalType::DOUBLE);
        forbidden_bind_calls=0;
        d::CastFunctionSet::Get(*custom.connection.context).RegisterCastFunction(
            reverse?d::LogicalType::DOUBLE:d::LogicalType::SMALLINT,
            reverse?d::LogicalType::SMALLINT:d::LogicalType::DOUBLE,throwing_direct_bind);
        check(!custom.compiler.unwrap_floating_literal(conversion,planning_node<c::Literal>(d::Value::DOUBLE(7))) && forbidden_bind_calls==0,
            "custom forward/inverse cast is rejected without invoking unused bind callback");
    }
    auto source=attr("x",true,d::LogicalType::SMALLINT);auto leaf=planning_node<c::LocalRelation>(Attrs{source});
    for(const Expr &conversion:{Expr(cast(f,source,d::LogicalType::DOUBLE)),Expr(cast(f,source,d::LogicalType::BIGINT,c::CastMode::Try))}) {
        const auto original=project(comparison(0,conversion,literal(d::Value::INTEGER(7).DefaultCastAs(conversion->data_type()))),leaf);
        check(unwrap->apply(original)==original,"floating without qualification and TRY conversion retain conservative original expression");
    }
    auto text=attr("text",true,d::LogicalType::VARCHAR);
    auto fallible=cast(f,cast(f,text,d::LogicalType::SMALLINT),d::LogicalType::BIGINT);
    auto protected_error=project(comparison(1,fallible,literal(d::Value::BIGINT(100000))),planning_node<c::LocalRelation>(Attrs{text}));
    check(fallible->throwable() && unwrap->apply(protected_error)==protected_error,
        "out-of-range NULL-safe equality cannot erase a throwing source conversion");
    const auto error_leaf=planning_node<c::LocalRelation>(Attrs{text});
    for(bool hashed:{false,true}) {
        const Expr membership=hashed?Expr(f.compiler.bind_in_set(planning_node<c::InSet>(fallible,
            c::LiteralValueSet({d::Value::BIGINT(100000)})))):Expr(f.compiler.bind_in(planning_node<c::In>(fallible,
            c::Expression::Children{literal(d::Value::BIGINT(100000))})));
        const auto input=project(planning_node<c::Not>(membership),error_leaf);
        check(unwrap->apply(input)==input,"discarding all out-of-range membership literals cannot erase a source conversion error");
    }
    auto constant=project(comparison(0,cast(f,literal(d::Value::SMALLINT(7)),d::LogicalType::BIGINT),literal(d::Value::BIGINT(7))),leaf);
    check(unwrap->apply(constant)==constant,"foldable source is left to constant folding");
    const auto widened=cast(f,source,d::LogicalType::BIGINT);
    const auto make_in = [&] { return project(f.compiler.bind_in(planning_node<c::In>(widened,
        c::Expression::Children{literal(d::Value::BIGINT(7))},true)),leaf); };
    const auto make_set = [&] { return project(f.compiler.bind_in_set(planning_node<c::InSet>(widened,
        c::LiteralValueSet({d::Value::BIGINT(7)}),true)),leaf); };
    rejects([&]{planning_node<Rule>(binder)->apply(make_in());},"requires native In binding");
    rejects([&]{planning_node<Rule>(binder)->apply(make_set());},"requires native InSet binding");
    auto wrong_in=Rule::InBinder::make(access,c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &,const NativeCapture &capture,e::PlanningBorrow<const c::In> request)
                -> e::PlanningBorrow<const c::In> {
            return compiler_for(capture).bind_in(planning_node<c::In>(request->value(),request->list().to_vector(),false));
        });
    auto wrong_set=Rule::InSetBinder::make(access,c::qualify_native(f.owner),
        [](e::PlanningOwnerAccess &,const NativeCapture &capture,e::PlanningBorrow<const c::InSet> request)
                -> e::PlanningBorrow<const c::InSet> {
            return compiler_for(capture).bind_in_set(planning_node<c::InSet>(request->child(),
                c::LiteralValueSet({d::Value::SMALLINT(8)}),request->legacy_null_in_empty_behavior()));
        });
    rejects([&]{planning_node<Rule>(binder,wrong_in,set_binder)->apply(make_in());},"incompatible native In binding");
    rejects([&]{planning_node<Rule>(binder,in_binder,wrong_set)->apply(make_set());},"incompatible native InSet binding");
    const auto nonliteral=f.compiler.bind_in(planning_node<c::In>(widened,c::Expression::Children{
        cast(f,literal(d::Value::SMALLINT(7)),d::LogicalType::BIGINT)}));
    const auto nonliteral_plan=project(nonliteral,leaf);
    check(unwrap->apply(nonliteral_plan)==nonliteral_plan,"foldable nonliteral IN item stays outside source literal-only rewrite");
    const auto rounded_input=[&] { return project(comparison(0,cast(f,source,d::LogicalType::DOUBLE),literal(d::Value::DOUBLE(0.6))),leaf); };
    for(int failure=0;failure<3;++failure) {
        auto invalid_rounding=Rule::RoundedFloating::make(access,failure,
            [](e::PlanningOwnerAccess &,const int &failure,e::PlanningBorrow<const c::Cast>,e::PlanningBorrow<const c::Literal>)
                    -> std::optional<std::pair<d::Value,int>> {
                if(failure==2)throw std::runtime_error("rounding-proof-failure");
                return std::make_pair(failure==0?d::Value::SMALLINT(1):d::Value::BIGINT(1),failure==0?0:-1);
            });
        rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,floating,floating_qualification,invalid_rounding)->apply(rounded_input());},
            failure==0?"invalid floating rounding direction":failure==1?"incompatible floating literal proof":"rounding-proof-failure");
    }
    const auto floating_input=project(comparison(0,cast(f,source,d::LogicalType::DOUBLE),literal(d::Value::DOUBLE(7))),leaf);
    auto invalid_floating=Rule::FloatingLiteral::make(access,std::tuple<>{},
        [](e::PlanningOwnerAccess &,const std::tuple<> &,e::PlanningBorrow<const c::Cast>,e::PlanningBorrow<const c::Literal>)
                -> std::optional<d::Value> { return d::Value::BIGINT(7); });
    rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,invalid_floating)->apply(floating_input);},"incompatible floating literal proof");
    auto failed_floating=Rule::FloatingLiteral::make(access,std::tuple<>{},
        [](e::PlanningOwnerAccess &,const std::tuple<> &,e::PlanningBorrow<const c::Cast>,e::PlanningBorrow<const c::Literal>)
                -> std::optional<d::Value> { throw std::runtime_error("floating-proof-failure"); });
    rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,failed_floating)->apply(floating_input);},"floating-proof-failure");
    const auto make_floating_membership=[&](bool hashed,bool null_only=false) {
        const auto conversion=cast(f,source,d::LogicalType::DOUBLE);
        const d::Value item=null_only?d::Value(d::LogicalType::DOUBLE):d::Value::DOUBLE(0.1);
        const Expr membership=hashed?Expr(f.compiler.bind_in_set(planning_node<c::InSet>(conversion,c::LiteralValueSet({item})))):
            Expr(f.compiler.bind_in(planning_node<c::In>(conversion,c::Expression::Children{literal(item)})));
        return project(membership,leaf);
    };
    auto unqualified=Rule::FloatingQualification::make(access,std::tuple<>{},
        [](e::PlanningOwnerAccess &,const std::tuple<> &,e::PlanningBorrow<const c::Cast>){return false;});
    for(bool hashed:{false,true}) {
        const auto input=make_floating_membership(hashed);
        check(planning_node<Rule>(binder,in_binder,set_binder,floating)->apply(input)==input,
            "literal roundtrip service alone cannot authorize dropping floating membership items");
        const auto unqualified_input=make_floating_membership(hashed);
        check(planning_node<Rule>(binder,in_binder,set_binder,failed_floating,unqualified)->apply(unqualified_input)==unqualified_input,
            "failed column qualification preserves membership without evaluating constant proof");
        rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,invalid_floating,floating_qualification)->apply(make_floating_membership(hashed));},
            "incompatible floating literal proof");
        rejects([&]{planning_node<Rule>(binder,in_binder,set_binder,failed_floating,floating_qualification)->apply(make_floating_membership(hashed));},
            "floating-proof-failure");
        const auto null_input=make_floating_membership(hashed,true);
        check(value(planning_node<Rule>(binder,in_binder,set_binder,failed_floating,floating_qualification)->apply(null_input))->resolved(),
            "qualified NULL-only membership needs no nonnull constant conversion");
    }
    auto eligible=project(comparison(0,cast(f,source,d::LogicalType::BIGINT),literal(d::Value::BIGINT(7))),leaf);
    rejects([&]{planning_node<Rule>()->apply(eligible);},"requires native comparison binding");
    auto invalid=Rule::ComparisonBinder::make(access,std::tuple<>{},
        [](e::PlanningOwnerAccess &,const std::tuple<> &,e::PlanningBorrow<const c::BinaryComparison> request){return request;});
    rejects([&]{planning_node<Rule>(invalid)->apply(eligible);},"incompatible native binding");
}
} // namespace

TEST(CatalystSimplifyCasts, UnwrapCompleteRule) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        unwrap_complete_rule(f);
    });
}

TEST(CatalystSimplifyCasts, UnwrapIntegralComparisons) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        unwrap_integral_comparisons(f);
    });
}

TEST(CatalystSimplifyCasts, Shapes) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        shapes(f);
    });
}

TEST(CatalystSimplifyCasts, NativeChains) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_chains(f);
    });
}

TEST(CatalystSimplifyCasts, CustomCasts) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        custom_casts();
    });
}

TEST(CatalystSimplifyCasts, UnusedDirectBind) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        unused_direct_bind();
    });
}

TEST(CatalystSimplifyCasts, NativeContainers) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_containers(f);
    });
}

TEST(CatalystSimplifyCasts, NativeFailureBoundaries) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_failure_boundaries(f);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
