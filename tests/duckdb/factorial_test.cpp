#include "cspark/native_planning/catalyst_math.hpp"
#include <cmath>
#include <limits>
#include "cspark/catalyst/optimizer/constant_folding.hpp"
#include "cspark/duckdb/expression_definition.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"

#include "cspark/catalyst/expressions/complex_type_extractors.hpp"

#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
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
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected UpdateFields rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return std::make_shared<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return std::make_shared<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}Expr null(){return literal(d::Value(d::LogicalType::INTEGER));}
auto project(Expr value,Plan child){return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(value,"result")},child);}
Expr value(Plan plan){return std::dynamic_pointer_cast<const c::Alias>(std::dynamic_pointer_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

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




auto factorial(Fixture &f,Expr child){return cspark::bind_native_factorial(f.connection,std::make_shared<c::Factorial>(child));}
void compare(Fixture &f,const std::string &type,const std::vector<std::string> &inputs){
    std::string values="(VALUES ";for(size_t i=0;i<inputs.size();++i){if(i)values+=',';values+="(CAST("+inputs[i]+" AS "+type+"))";}values+=") t(v)";
    auto input=f.connection.Query("SELECT v FROM "+values);check(!input->HasError(),"native factorial input fixture");auto v=attr("v",true,input->GetTypes()[0]);Plan leaf=std::make_shared<c::LocalRelation>(Attrs{v});Rows rows;
    for(size_t i=0;i<input->RowCount();++i)rows.push_back({input->Collection().GetValue(0,i)});
    auto expression=factorial(f,v);check(expression->resolved()&&expression->nullable()&&expression->null_intolerant()&&expression->data_type()==d::LogicalType::HUGEINT,"factorial source facts and native HUGEINT type");
    auto expected=f.connection.Query("SELECT factorial(v) FROM "+values);expected->Complete();
    if(expected->HasError()){
        bool failed=false;try{execute_branch(f,project(expression,leaf),leaf,rows);}catch(const d::Exception &error){failed=true;check(d::ErrorData(error).Type()==expected->GetErrorType(),"native factorial error class");}check(failed,"factorial errors retained");
    }else{
        std::vector<std::string> results;for(size_t i=0;i<expected->RowCount();++i)results.push_back(expected->Collection().GetValue(0,i).ToString());
        check(execute_branch(f,project(expression,leaf),leaf,rows)==results,"native factorial full Task values/NULL/duplicates");
    }
    check(execute_branch(f,project(expression,leaf),leaf,{}).empty(),"native factorial empty Task");
}
class Lookalike final:public c::NativeScalarFunction{
public:
    explicit Lookalike(std::shared_ptr<const c::NativeScalarFunction> original):original_(std::move(original)){}
    std::vector<c::AnnotatedType> input_types()const override{return original_->input_types();}
    const c::AnnotatedType &result_type()const override{return original_->result_type();}
    const std::string &debug_name()const override{return original_->debug_name();}
    bool deterministic()const override{return original_->deterministic();}bool throwable()const override{return original_->throwable();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}size_t hash_code()const override{return original_->hash_code();}
private:const std::shared_ptr<const c::NativeScalarFunction> original_;
};
void contracts(Fixture &f){
    c::Origin origin;origin.line=7;auto raw=c::CurrentOrigin::with_origin(origin,[&]{return std::make_shared<c::Factorial>(number(5));});check(!raw->resolved()&&raw->nullable(),"unbound permanent Factorial descriptor");
    const c::TreeNodeTag<std::string> tag{"factorial-test"};raw->set_tag_value(tag,std::string("kept"));auto bound=cspark::bind_native_factorial(f.connection,raw);
    check(bound->origin().line==origin.line&&bound->get_tag_value(tag)==std::optional<std::string>{"kept"},"binding retains source origin and tags");
    check(bound->foldable()&&bound->deterministic()&&bound->throwable()&&bound->pretty_name()=="factorial","Factorial source flags and native error capability");
    check(f.compiler.evaluate_constant(bound)==d::Value::HUGEINT(120),"factorial independent expected value");
    auto clone=std::dynamic_pointer_cast<const c::Factorial>(bound->clone());check(clone->fast_equals(*bound)&&clone->binding_matches_input(),"factorial clone retains native definition");
    auto stale=std::dynamic_pointer_cast<const c::Factorial>(bound->with_new_children({literal(d::Value::SMALLINT(5))}));check(!stale->binding_matches_input(),"factorial type change invalidates binding");rejects([&]{f.compiler.compile(stale);},"requires a resolved expression");rejects([&]{cspark::restore_native_factorial(f.connection,*stale);},"valid native definition provider");
    auto fake=std::make_shared<c::Factorial>(number(5),std::make_shared<Lookalike>(bound->function()));check(fake->binding_matches_input(),"lookalike can imitate metadata");rejects([&]{f.compiler.compile(fake);},"valid native definition provider");
    for(auto x:{-1,34,40,std::numeric_limits<int32_t>::max(),std::numeric_limits<int32_t>::min()}){
        auto expression=factorial(f,number(x));auto compiled=f.compiler.compile(expression);check(bool(compiled),"factorial binding/compile never evaluates invalid constant");
        bool failed=false;try{f.compiler.evaluate_constant(expression);}catch(const d::Exception &error){failed=true;check(d::ErrorData(error).Type()==d::ExceptionType::OUT_OF_RANGE,"factorial independent native domain/overflow class");}check(failed,"factorial invalid input errors");
    }
    check(f.compiler.evaluate_constant(factorial(f,number(0)))==d::Value::HUGEINT(1),"0 factorial is one");
    check(f.compiler.evaluate_constant(factorial(f,number(20)))==d::Value::HUGEINT(2432902008176640000LL),"source factorial boundary 20 retains exact native value");
    check(f.compiler.evaluate_constant(factorial(f,number(21)))==d::Value("51090942171709440000").DefaultCastAs(d::LogicalType::HUGEINT),"native factorial extends past Spark NULL cutoff");
    for(auto value:{d::Value("text"),d::Value::DOUBLE(2)})rejects([&]{factorial(f,literal(value));},"integral input family");
    rejects([&]{factorial(f,literal(d::Value::BIGINT(5)));},"No function matches");
    auto variable=attr("v");Plan leaf=std::make_shared<c::LocalRelation>(Attrs{variable});auto nested=factorial(f,std::make_shared<c::If>(c::Literal::true_literal(),variable,number(0)));
    check(execute_branch(f,project(nested,leaf),leaf,Rows{{d::Value::INTEGER(5)},{d::Value(d::LogicalType::INTEGER)}})==std::vector<std::string>{"120","NULL"},"factorial compiles full child and retains NULL");
    c::ConstantFolding folding([&](const Expr &expression){return f.compiler.evaluate_for_folding(expression);});
    auto conditional=std::make_shared<c::If>(c::Literal::true_literal(),factorial(f,number(5)),factorial(f,number(-1)));
    auto original=project(conditional,leaf);auto optimized=folding.apply(original);
    check(std::dynamic_pointer_cast<const c::Literal>(value(optimized))&&value(optimized)->data_type()==d::LogicalType::HUGEINT,"native Factorial participates in source ConstantFolding");
    check(execute_branch(f,original,leaf,Rows{{1}})==execute_branch(f,optimized,leaf,Rows{{1}}),"folding preserves inactive factorial error branch");
}
void restoration(){
    Expr frozen;{Fixture producer;frozen=factorial(producer,number(5));}
    Fixture consumer;check(consumer.compiler.evaluate_constant(frozen)==d::Value::HUGEINT(120),"Factorial restores after producer destruction");
    auto ieee=consumer.connection.Query("SET ieee_floating_point_ops=false");check(!ieee->HasError(),"factorial unrelated IEEE change");
    check(consumer.compiler.evaluate_constant(frozen)==d::Value::HUGEINT(120),"Factorial kernel has no IEEE callback dependency");
    auto dialect=consumer.connection.Query("SET dialect_compatibility_mode='spark'");check(!dialect->HasError(),"factorial changed dialect");rejects([&]{consumer.compiler.evaluate_constant(frozen);},"binding environment changed");
}
} // namespace
int main(){try{Fixture f;for(auto type:{"TINYINT","SMALLINT","INTEGER"}){
    std::vector<std::string> inputs;for(int i=0;i<=20;++i)inputs.push_back(std::to_string(i));inputs.insert(inputs.end(),{"21","30","33","NULL","5"});compare(f,type,inputs);for(auto x:{"-1","34","40"})compare(f,type,{x});
}contracts(f);restoration();std::cout<<"Native Factorial passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
