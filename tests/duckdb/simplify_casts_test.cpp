#include "../planning_fixture.hpp"
#include "../execution/managed_physical_fixture.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "cspark/native_planning/planning_connection.hpp"
#include "cspark/catalyst/optimizer/simplify_casts.hpp"
#include <duckdb/function/cast/cast_function_set.hpp>
#include <limits>
#include <tuple>
#include <duckdb/common/error_data.hpp>
#include "cspark/catalyst/optimizer/null_propagation.hpp"
#include "cspark/catalyst/optimizer/constant_folding.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/optimizer/optimize_in.hpp"
#include "cspark/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/in_subquery.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/objects/assert_not_null.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/spark_task/region.hpp"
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
#include <algorithm>
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace e=cspark::execution;namespace d=duckdb;
using cspark::test::planning_node;
using cspark::test::planning_cast;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected NullPropagation rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}Expr null(){return literal(d::Value(d::LogicalType::INTEGER));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
Expr value(Plan plan){return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture {
    d::DuckDB database{nullptr};cspark::NativePlanningConnection owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(database));d::Connection &connection=*owner.get();cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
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
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(size_t)const override{return {};}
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
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const cspark::NativeTaskIndexAllocator &allocate){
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
    uint64_t next=1000;cspark::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    cspark::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=cspark::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}


e::PlanningBorrow<const c::Cast> cast(Fixture &f,Expr child,d::LogicalType type,c::CastMode mode=c::CastMode::Native,c::TypeAnnotationsPtr annotations={}){
    return f.compiler.bind_cast(planning_node<c::Cast>(std::move(child),std::move(type),mode,std::nullopt,std::move(annotations)));
}
using NativeCapture=c::QualifiedNative<cspark::NativePlanningConnection>;
auto compiler_for(const NativeCapture &capture){return cspark::CatalystExpressionCompiler(*capture.get().get(),c::AttributeSeq({}));}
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
} // namespace
int main(){cspark::test::initialize_planner_conf();try{cspark::test::physical::owner_run([]{Fixture f;shapes(f);native_chains(f);custom_casts();unused_direct_bind();native_containers(f);native_failure_boundaries(f);});std::cout<<"SimplifyCasts source branches and native cast semantics passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
