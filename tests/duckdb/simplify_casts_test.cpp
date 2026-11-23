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
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected NullPropagation rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return std::make_shared<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return std::make_shared<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}Expr null(){return literal(d::Value(d::LogicalType::INTEGER));}
auto project(Expr value,Plan child){return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(value,"result")},child);}
Expr value(Plan plan){return std::dynamic_pointer_cast<const c::Alias>(std::dynamic_pointer_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    std::shared_ptr<c::AttributeReference>a=attr("a"),b=attr("b",false);Plan leaf=std::make_shared<c::LocalRelation>(Attrs{a,b});
    c::CastSupport::CastFactory casts(){return [&](Expr child,d::LogicalType target){return compiler.bind_cast(std::make_shared<c::Cast>(child,target));};}
    c::NullPropagation::Bindings counts(){return {[](const c::AggregateFunction &function){return cspark::native_count_role(function)==cspark::NativeCountRole::Arguments;},[&](Expr child){return cspark::bind_native_count(connection,child);}};}
    c::NullPropagation rule(c::NullPropagation::Options options={}){return c::NullPropagation(casts(),counts(),options);}
};
class Input final:public e::LeafExecNode{
public:
    explicit Input(Attrs output):output_(std::move(output)){}
    Attributes output()const override{return output_;}c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return std::make_shared<Input>(output_);}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output_==static_cast<const Input&>(other).output_;}
    size_t parameter_hash()const override{return output_.size();}
    BatchRDDPtr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:const Attrs output_;
};
class Inputs final:public e::SparkStrategy{
public:
    std::vector<std::pair<Plan,e::SparkPlan::Ptr>> bindings;
    Candidates apply(const Plan &logical)const override{for(const auto &binding:bindings)if(binding.first==logical)return {binding.second};return {};}
};
class Planner final:public e::SparkPlanner{
public:std::vector<StrategyPtr> configured;std::vector<StrategyPtr> strategies()const override{return configured;}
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
    auto input_plan=std::make_shared<Input>(leaf->output());auto inputs=std::make_shared<Inputs>();inputs->bindings={{leaf,input_plan}};
    auto planner=std::make_shared<Planner>();planner->configured={inputs,std::make_shared<e::BasicOperators>()};auto prepared=e::exchange::EnsureRequirements().apply(planner->plan(logical).next());
    uint64_t next=1000;cspark::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    cspark::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=cspark::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}


std::shared_ptr<const c::Cast> cast(Fixture &f,Expr child,d::LogicalType type,c::CastMode mode=c::CastMode::Native,c::TypeAnnotationsPtr annotations={}){
    return f.compiler.bind_cast(std::make_shared<c::Cast>(std::move(child),std::move(type),mode,std::nullopt,std::move(annotations)));
}
c::SimplifyCasts::Bindings bindings(Fixture &f){return {[&](const auto &source,const auto &target){return f.compiler.is_safe_numeric_widening(source,target);},[&](const auto &node){return f.compiler.bind_cast(node);}};}
c::SimplifyCasts rule(Fixture &f){return c::SimplifyCasts(bindings(f));}
class Executor final:public c::RuleExecutor<c::LogicalPlan>{
public:explicit Executor(Fixture &f):f_(f){}
protected:std::string name()const override{return "SourceSimplifyCasts";}std::vector<Batch>batches()const override{return {{"SimplifyCasts",fixed_point(50),{std::make_shared<c::SimplifyCasts>(bindings(f_))}}};}
private:Fixture &f_;
};
auto annotated_attr(const char *name,d::LogicalType type,c::TypeAnnotationsPtr annotations){return std::make_shared<c::AttributeReference>(name,type,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},std::move(annotations));}
void shapes(Fixture &f){
    check(value(rule(f).apply(project(cast(f,f.a,d::LogicalType::INTEGER),f.leaf)))==f.a,"identity cast removed from bound native no-op");
    auto unbound=std::make_shared<c::Cast>(f.a,d::LogicalType::INTEGER);auto unbound_plan=project(unbound,f.leaf);check(rule(f).apply(unbound_plan)==unbound_plan,"unbound cast cannot invent native facts");
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::LIST(d::LogicalType::INTEGER),d::LogicalType::MAP(d::LogicalType::VARCHAR,d::LogicalType::INTEGER)}){
        for(bool tighten:{false,true}){
            auto from=type.id()==d::LogicalTypeId::MAP?c::TypeAnnotations::map(type,tighten):c::TypeAnnotations::collection(type,tighten);
            auto to=type.id()==d::LogicalTypeId::MAP?c::TypeAnnotations::map(type,!tighten):c::TypeAnnotations::collection(type,!tighten);
            auto a=annotated_attr("a",type,from);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});auto expression=cast(f,a,type,c::CastMode::Native,to);auto original=project(expression,leaf);auto result=rule(f).apply(original);
            check(tighten?value(result)==expression:value(result)==a,"source collection annotation relaxation removes, tightening preserves cast");
        }
    }
    auto inner=cast(f,f.a,d::LogicalType::BIGINT);auto outer=cast(f,inner,d::LogicalType::DECIMAL(22,1));
    outer->set_tag_value(c::Cast::user_specified_cast,std::monostate{});
    auto simplified=std::dynamic_pointer_cast<const c::Cast>(value(rule(f).apply(project(outer,f.leaf))));check(simplified&&simplified->child()==f.a&&simplified->binding_matches_input()&&simplified->data_type()==outer->data_type(),"rebound single cast keeps outer target");
    check(simplified->get_tag_value(c::Cast::user_specified_cast).has_value(),"outer cast tags survive direct rebinding");
    check(value(rule(f).apply(project(std::make_shared<c::IsNotNull>(inner),f.leaf)))->fast_equals(*std::make_shared<c::IsNotNull>(f.a)),"IsNotNull drops proven numeric widening conversion");
    auto unsafe=cast(f,f.a,d::LogicalType::SMALLINT);auto notnull=project(std::make_shared<c::IsNotNull>(unsafe),f.leaf);check(rule(f).apply(notnull)==notnull,"IsNotNull retains narrowing conversion and possible error");
    auto throwing=std::make_shared<c::AssertNotNull>(f.a);auto wrapped=cast(f,throwing,d::LogicalType::BIGINT);auto unwrapped=value(rule(f).apply(project(std::make_shared<c::IsNotNull>(wrapped),f.leaf)));
    check(unwrapped->fast_equals(*std::make_shared<c::IsNotNull>(throwing)),"IsNotNull retains original child assertion error");
    rejects([&]{c::SimplifyCasts().apply(project(outer,f.leaf));},"widening qualification service");
    auto bad=bindings(f);bad.bind_cast=[&](const auto &node){return cast(f,number(3),node->data_type());};
    rejects([&]{c::SimplifyCasts(bad).apply(project(outer,f.leaf));},"incompatible descriptor");
    auto facts=*inner->native_binding();facts.safe_numeric_widening=false;auto conservative=inner->with_native_binding(facts);check(!inner->fast_equals(*conservative)&&inner->hash_code()!=conservative->hash_code(),"native numeric proof participates in immutable identity");
    auto original=project(std::make_shared<c::IsNotNull>(conservative),f.leaf);check(rule(f).apply(original)==original,"missing proof keeps legal conversion");
    for(const auto &types:std::vector<std::tuple<d::LogicalType,d::LogicalType,d::LogicalType>>{
        {d::LogicalType::DATE,d::LogicalType::DECIMAL(10,2),d::LogicalType::DECIMAL(24,2)},
        {d::LogicalType::DATE,d::LogicalType::TIMESTAMP,d::LogicalType::VARCHAR},
        {d::LogicalType::TIMESTAMP,d::LogicalType::BIGINT,d::LogicalType::VARCHAR}}){
        auto a=attr("a",true,std::get<0>(types));auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});
        auto expression=cast(f,cast(f,a,std::get<1>(types)),std::get<2>(types));auto original=project(expression,leaf);
        check(value(rule(f).apply(original))==expression,"source Date/Timestamp chains remain outside numeric cast simplification; no unsupported execution claim");
    }
    rejects([&]{rule(f).apply(nullptr);},"null SimplifyCasts");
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
        auto a=attr("value",true,test.source);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});
        for(auto mode:{c::CastMode::Native,c::CastMode::Try}){
            auto inner=cast(f,a,test.middle,mode),outer=cast(f,inner,test.target,mode);auto original=project(outer,leaf);auto optimized=Executor(f).execute(original);auto result=std::dynamic_pointer_cast<const c::Cast>(value(optimized));
            check(result&&(result->child()==a)==test.simplifies&&result->mode()==mode,"source chain matching with native widening domain");
            Rows rows{{d::Value(test.source)},{d::Value::INTEGER(1).DefaultCastAs(test.source)},{d::Value::INTEGER(1).DefaultCastAs(test.source)},{d::Value::INTEGER(7).DefaultCastAs(test.source)}};
            for(bool empty:{false,true})check(execute_branch(f,original,leaf,empty?Rows{}:rows)==execute_branch(f,optimized,leaf,empty?Rows{}:rows),"native chain rewrite preserves output types and NULL/duplicate/empty values");
        }
    }
    for(const auto &types:std::vector<std::pair<d::LogicalType,d::LogicalType>>{{d::LogicalType::INTEGER,d::LogicalType::BIGINT},{d::LogicalType::INTEGER,d::LogicalType::DECIMAL(18,1)},{d::LogicalType::DECIMAL(18,0),d::LogicalType::BIGINT}}){
        const auto &source=types.first;auto a=attr("value",true,source);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});auto expression=cast(f,a,types.second);auto original=project(std::make_shared<c::IsNotNull>(expression),leaf);auto optimized=Executor(f).execute(original);
        check(value(optimized)->fast_equals(*std::make_shared<c::IsNotNull>(a)),"source IsNotNull numeric widening cases");Rows rows{{d::Value(source)},{d::Value::INTEGER(7).DefaultCastAs(source)}};
        check(execute_branch(f,original,leaf,rows)==execute_branch(f,optimized,leaf,rows),"native IsNotNull conversion removal equivalence");
    }
    auto a=attr("value",true,d::LogicalType::BIGINT);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});auto original=project(cast(f,cast(f,a,d::LogicalType::FLOAT),d::LogicalType::DOUBLE),leaf);auto optimized=Executor(f).execute(original);
    Rows rows{{d::Value::BIGINT(16777217)},{d::Value::BIGINT(std::numeric_limits<int64_t>::max())}};
    auto direct=project(cast(f,a,d::LogicalType::DOUBLE),leaf);check(execute_branch(f,original,leaf,rows)!=execute_branch(f,direct,leaf,rows),"native floating intermediate can lose precision, source linear priority cannot be imported blindly");
    check(execute_branch(f,original,leaf,rows)==execute_branch(f,optimized,leaf,rows),"floating intermediate remains intact");
}
void native_containers(Fixture &f){
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::LIST(d::LogicalType::INTEGER),d::LogicalType::MAP(d::LogicalType::VARCHAR,d::LogicalType::INTEGER)}){
        const bool map=type.id()==d::LogicalTypeId::MAP;
        auto from=map?c::TypeAnnotations::map(type,false):c::TypeAnnotations::collection(type,false);
        auto to=map?c::TypeAnnotations::map(type,true):c::TypeAnnotations::collection(type,true);
        auto a=annotated_attr("a",type,from);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});auto original=project(cast(f,a,type,c::CastMode::Native,to),leaf);auto optimized=Executor(f).execute(original);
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
        auto a=attr("a",true,test.from);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});Rows rows{{test.value}};
        for(auto mode:{c::CastMode::Native,c::CastMode::Try}){
            auto original=project(std::make_shared<c::IsNotNull>(cast(f,a,test.to,mode)),leaf);auto optimized=Executor(f).execute(original);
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
        auto a=attr("a");auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});auto inner=cast(f,a,middle),outer=cast(f,inner,target);auto original=project(outer,leaf);auto actual=rule(f).apply(original);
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
    auto a=attr("a");auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});auto original=project(cast(f,cast(f,a,d::LogicalType::BIGINT),d::LogicalType::DECIMAL(22,1)),leaf);
    check(forbidden_bind_calls==0,"original two cast edges do not bind unused direct conversion");
    auto optimized=rule(f).apply(original);check(value(optimized)==value(original)&&forbidden_bind_calls==0,"optional simplification must reject unused override before invoking its bind callback");
    check(execute_branch(f,original,leaf,Rows{{1},{2}})==execute_branch(f,optimized,leaf,Rows{{1},{2}}),"legal original native Task remains executable with failing unused conversion");
}
} // namespace
int main(){try{Fixture f;shapes(f);native_chains(f);custom_casts();unused_direct_bind();native_containers(f);native_failure_boundaries(f);std::cout<<"SimplifyCasts source branches and native cast semantics passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
