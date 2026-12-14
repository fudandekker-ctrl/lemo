#include "lemo/native_planning/catalyst_math.hpp"
#include <cmath>
#include <limits>
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"

#include "lemo/catalyst/expressions/complex_type_extractors.hpp"

#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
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
#include <algorithm>
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using Access=e::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected UpdateFields rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}Expr null(){return literal(d::Value(d::LogicalType::INTEGER));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
Expr value(Plan plan){return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture {
    d::DuckDB database{nullptr};
    lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    d::Connection &connection=*lease.get();lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

};
auto make_folding(Fixture &fixture){
    auto access=e::CurrentAccess::get();
    using Captures=std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>>;
    auto evaluator=c::ConstantEvaluator::make(access,Captures{c::qualify_native(fixture.lease)},
        [](Access &,const Captures &values,const Expr &expression)->c::ConstantEvaluation{
            lemo::CatalystExpressionCompiler compiler(*std::get<0>(values).get().get(),c::AttributeSeq({}));
            return compiler.evaluate_for_folding(expression);
        });
    return planning_node<c::ConstantFolding>(evaluator);
}
class Input final:public e::LeafExecNode{
    using Stored=typename c::FieldCodec<Attrs>::Stored;
    using Fields=c::PlanningFields<Stored>;
    struct GCArgs{GCBase base;Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Input>;
    static GCArgs prepare(Access &access,Attrs output){
        auto base=prepare_base(access);
        auto fields=c::FieldCodec<Attrs>::store(access,output);
        return {std::move(base),Fields(std::make_tuple(std::move(fields)))};
    }
public:
    Input(Access &access,GCArgs &&args)noexcept:LeafExecNode(access,std::move(args.base)),fields_(std::move(args.fields)){}
    Attributes output()const override{auto access=e::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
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
private:Fields fields_;
};
class Inputs final:public e::SparkStrategy{
    using Bindings=std::vector<std::pair<Plan,e::SparkPlan::Ptr>>;
    using Stored=typename c::FieldCodec<Bindings>::Stored;
    using Fields=c::PlanningFields<Stored>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Inputs>;
    static GCArgs prepare(Access &access,Bindings bindings){return {Fields(std::make_tuple(c::FieldCodec<Bindings>::store(access,bindings)))};}
public:
    Inputs(Access &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    Candidates apply(const Plan &logical)const override{
        auto access=e::CurrentAccess::get();
        for(const auto &binding:fields_.get<0>())if(access.same_identity(access.local(binding.first),logical))return {access.local(binding.second)};
        return {};
    }
    void Trace(cppgc::Visitor *visitor)const override{SparkStrategy::Trace(visitor);fields_.Trace(visitor);}
private:Fields fields_;
};
class Planner final:public e::SparkPlanner{
    using Strategies=std::vector<StrategyPtr>;
    using Stored=typename c::FieldCodec<Strategies>::Stored;
    using Fields=c::PlanningFields<Stored>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Planner>;
    static GCArgs prepare(Access &access,Strategies strategies){return {Fields(std::make_tuple(c::FieldCodec<Strategies>::store(access,strategies)))};}
public:
    Planner(Access &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    Strategies strategies()const override{auto access=e::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
private:Fields fields_;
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
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(std::vector<std::pair<Plan,e::SparkPlan::Ptr>>{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}




auto factorial(Fixture &f,Expr child){return lemo::bind_native_factorial(f.connection,planning_node<c::Factorial>(child));}
void compare(Fixture &f,const std::string &type,const std::vector<std::string> &inputs){
    std::string values="(VALUES ";for(size_t i=0;i<inputs.size();++i){if(i)values+=',';values+="(CAST("+inputs[i]+" AS "+type+"))";}values+=") t(v)";
    auto input=f.connection.Query("SELECT v FROM "+values);check(!input->HasError(),"native factorial input fixture");auto v=attr("v",true,input->GetTypes()[0]);Plan leaf=planning_node<c::LocalRelation>(Attrs{v});Rows rows;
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
    using Fields=c::PlanningFields<cppgc::Member<const c::NativeScalarFunction>>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Lookalike>;
    static GCArgs prepare(Access &access,e::PlanningBorrow<const c::NativeScalarFunction> original){return {Fields(std::make_tuple(access.member(original)))};}
    e::PlanningBorrow<const c::NativeScalarFunction> original()const{auto access=e::CurrentAccess::get();return access.local(fields_.get<0>());}
public:
    Lookalike(Access &access,GCArgs &&args)noexcept:NativeScalarFunction(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{NativeScalarFunction::Trace(visitor);fields_.Trace(visitor);}

    std::vector<c::AnnotatedType> input_types()const override{return original()->input_types();}
    const c::AnnotatedType &result_type()const override{return original()->result_type();}
    const std::string &debug_name()const override{return original()->debug_name();}
    bool deterministic()const override{return original()->deterministic();}bool throwable()const override{return original()->throwable();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}size_t hash_code()const override{return original()->hash_code();}
private:Fields fields_;
};
void contracts(Fixture &f){
    c::Origin origin;origin.line=7;auto raw=c::CurrentOrigin::with_origin(origin,[&]{return planning_node<c::Factorial>(number(5));});check(!raw->resolved()&&raw->nullable(),"unbound permanent Factorial descriptor");
    const c::TreeNodeTag<std::string> tag{"factorial-test"};raw->set_tag_value(tag,std::string("kept"));auto bound=lemo::bind_native_factorial(f.connection,raw);
    check(bound->origin().line==origin.line&&bound->get_tag_value(tag)==std::optional<std::string>{"kept"},"binding retains source origin and tags");
    check(bound->foldable()&&bound->deterministic()&&bound->throwable()&&bound->pretty_name()=="factorial","Factorial source flags and native error capability");
    check(f.compiler.evaluate_constant(bound)==d::Value::HUGEINT(120),"factorial independent expected value");
    auto clone=planning_cast<const c::Factorial>(bound->clone());check(clone->fast_equals(*bound)&&clone->binding_matches_input(),"factorial clone retains native definition");
    auto stale=planning_cast<const c::Factorial>(bound->with_new_children({literal(d::Value::SMALLINT(5))}));check(!stale->binding_matches_input(),"factorial type change invalidates binding");rejects([&]{f.compiler.compile(stale);},"requires a resolved expression");rejects([&]{lemo::restore_native_factorial(f.connection,*stale);},"valid native definition provider");
    auto fake=planning_node<c::Factorial>(number(5),planning_node<Lookalike>(bound->function()));check(fake->binding_matches_input(),"lookalike can imitate metadata");rejects([&]{f.compiler.compile(fake);},"valid native definition provider");
    for(auto x:{-1,34,40,std::numeric_limits<int32_t>::max(),std::numeric_limits<int32_t>::min()}){
        auto expression=factorial(f,number(x));auto compiled=f.compiler.compile(expression);check(bool(compiled),"factorial binding/compile never evaluates invalid constant");
        bool failed=false;try{f.compiler.evaluate_constant(expression);}catch(const d::Exception &error){failed=true;check(d::ErrorData(error).Type()==d::ExceptionType::OUT_OF_RANGE,"factorial independent native domain/overflow class");}check(failed,"factorial invalid input errors");
    }
    check(f.compiler.evaluate_constant(factorial(f,number(0)))==d::Value::HUGEINT(1),"0 factorial is one");
    check(f.compiler.evaluate_constant(factorial(f,number(20)))==d::Value::HUGEINT(2432902008176640000LL),"source factorial boundary 20 retains exact native value");
    check(f.compiler.evaluate_constant(factorial(f,number(21)))==d::Value("51090942171709440000").DefaultCastAs(d::LogicalType::HUGEINT),"native factorial extends past Spark NULL cutoff");
    for(auto value:{d::Value("text"),d::Value::DOUBLE(2)})rejects([&]{factorial(f,literal(value));},"integral input family");
    rejects([&]{factorial(f,literal(d::Value::BIGINT(5)));},"No function matches");
    auto variable=attr("v");Plan leaf=planning_node<c::LocalRelation>(Attrs{variable});auto nested=factorial(f,planning_node<c::If>(c::Literal::true_literal(),variable,number(0)));
    check(execute_branch(f,project(nested,leaf),leaf,Rows{{d::Value::INTEGER(5)},{d::Value(d::LogicalType::INTEGER)}})==std::vector<std::string>{"120","NULL"},"factorial compiles full child and retains NULL");
    auto folding=make_folding(f);
    auto conditional=planning_node<c::If>(c::Literal::true_literal(),factorial(f,number(5)),factorial(f,number(-1)));
    auto original=project(conditional,leaf);auto optimized=folding->apply(original);
    check(planning_cast<const c::Literal>(value(optimized))&&value(optimized)->data_type()==d::LogicalType::HUGEINT,"native Factorial participates in source ConstantFolding");
    const std::vector<std::string> expected{"120"};
    check(execute_branch(f,original,leaf,Rows{{1}})==expected &&
          execute_branch(f,optimized,leaf,Rows{{1}})==expected,"folding preserves the selected factorial value and inactive error branch");
}
void restoration(){
    Expr frozen;{Fixture producer;frozen=factorial(producer,number(5));}
    Fixture consumer;check(consumer.compiler.evaluate_constant(frozen)==d::Value::HUGEINT(120),"Factorial restores after producer destruction");
    d::DuckDB settings_database(nullptr);
    d::Connection non_ieee(settings_database);
    auto ieee = non_ieee.Query("SET ieee_floating_point_ops=false");
    check(!ieee->HasError(), "configure independent non-IEEE connection");
    lemo::CatalystExpressionCompiler non_ieee_compiler(non_ieee, c::AttributeSeq({}));
    rejects([&] { non_ieee_compiler.evaluate_constant(frozen); }, "binding environment changed");
    const auto rebound = lemo::bind_native_factorial(non_ieee, planning_node<c::Factorial>(number(5)));
    check(non_ieee_compiler.evaluate_constant(rebound) == d::Value::HUGEINT(120),
        "result is unchanged after rebinding in the non-IEEE environment");

    d::DuckDB dialect_database(nullptr);
    d::Connection other_dialect(dialect_database);
    auto dialect = other_dialect.Query("SET dialect_compatibility_mode='spark'");
    check(!dialect->HasError(), "configure independent Spark dialect connection");
    lemo::CatalystExpressionCompiler dialect_compiler(other_dialect, c::AttributeSeq({}));
    rejects([&] { dialect_compiler.evaluate_constant(frozen); }, "binding environment changed");
}
} // namespace
int main(){try{e::PlanningHeapHost host;host.invoke([](Access &){Fixture f;for(auto type:{"TINYINT","SMALLINT","INTEGER"}){
    std::vector<std::string> inputs;for(int i=0;i<=20;++i)inputs.push_back(std::to_string(i));inputs.insert(inputs.end(),{"21","30","33","NULL","5"});compare(f,type,inputs);for(auto x:{"-1","34","40"})compare(f,type,{x});
}contracts(f);restoration();});host.close();std::cout<<"Native Factorial passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
