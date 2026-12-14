#include "gtest_runner.hpp"
#include "lemo/common/native_engine_identity.hpp"
#include "lemo/native_planning/catalyst_math.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include <cmath>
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
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected UpdateFields rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

};
class Input final:public e::LeafExecNode{
    using Stored = typename c::FieldCodec<Attrs>::Stored;
    struct GCArgs { GCBase base; c::PlanningFields<Stored> fields; };
    friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attrs output) {
        auto base = prepare_base(access);
        auto stored = c::FieldCodec<Attrs>::store(access, output);
        return {std::move(base), c::PlanningFields<Stored>(std::make_tuple(std::move(stored)))};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output()const override{auto access=e::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return planning_node<Input>(output());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output()==static_cast<const Input&>(other).output();}
    size_t parameter_hash()const override{return output().size();}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:const c::PlanningFields<Stored> fields_;
};
class Inputs final:public e::SparkStrategy{
public:
    using Bindings=std::vector<std::pair<Plan,e::SparkPlan::Ptr>>;
private:
    using Stored=typename c::FieldCodec<Bindings>::Stored;
    struct GCArgs { c::PlanningFields<Stored> fields; };
    friend struct c::NodeFactory<Inputs>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,const Bindings &bindings){
        return {c::PlanningFields<Stored>(std::make_tuple(c::FieldCodec<Bindings>::store(access,bindings)))};
    }
public:
    Inputs(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{SparkStrategy::Trace(visitor);fields_.Trace(visitor);}
    Candidates apply(const Plan &logical)const override{
        auto access=e::CurrentAccess::get();
        for(const auto &binding:c::FieldRead<Stored>::read(access,fields_.get<0>()))if(binding.first==logical)return {binding.second};
        return {};
    }
private:const c::PlanningFields<Stored> fields_;
};
class Planner final:public e::SparkPlanner{
    using Strategies=std::vector<StrategyPtr>;
    using Stored=typename c::FieldCodec<Strategies>::Stored;
    struct GCArgs { c::PlanningFields<Stored> fields; };
    friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,const Strategies &strategies){
        return {c::PlanningFields<Stored>(std::make_tuple(c::FieldCodec<Strategies>::store(access,strategies)))};
    }
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
    std::vector<StrategyPtr> strategies()const override{auto access=e::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
private:const c::PlanningFields<Stored> fields_;
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const lemo::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

bool same_values(const std::vector<d::Value> &actual,const std::vector<d::Value> &expected) {
    if(actual.size()!=expected.size())return false;
    for(size_t i=0;i<expected.size();++i) {
        if(!actual[i].type().EqualsIncludingCollation(expected[i].type())||!d::Value::NotDistinctFrom(actual[i],expected[i]))return false;
        if(!actual[i].IsNull()&&(actual[i].type()==d::LogicalType::FLOAT||actual[i].type()==d::LogicalType::DOUBLE)) {
            const double a=actual[i].GetValue<double>(),b=expected[i].GetValue<double>();
            if(a==0&&b==0&&std::signbit(a)!=std::signbit(b))return false;
        }
    }
    return true;
}

std::vector<d::Value> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(Inputs::Bindings{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<d::Value> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i));return values;
}




using Kind=c::UnaryMathKind;
e::PlanningBorrow<const c::UnaryMathExpression> raw(Kind kind,Expr child){
    switch(kind){
    case Kind::Acos: return planning_node<c::Acos>(child);
    case Kind::Asin: return planning_node<c::Asin>(child);
    case Kind::Atan: return planning_node<c::Atan>(child);
    case Kind::Cbrt: return planning_node<c::Cbrt>(child);
    case Kind::Ceil: return planning_node<c::Ceil>(child);
    case Kind::Cos: return planning_node<c::Cos>(child);
    case Kind::Sec: return planning_node<c::Sec>(child);
    case Kind::Cosh: return planning_node<c::Cosh>(child);
    case Kind::Acosh: return planning_node<c::Acosh>(child);
    case Kind::Exp: return planning_node<c::Exp>(child);
    case Kind::Expm1: return planning_node<c::Expm1>(child);
    case Kind::Floor: return planning_node<c::Floor>(child);
    case Kind::Log: return planning_node<c::Log>(child);
    case Kind::Log2: return planning_node<c::Log2>(child);
    case Kind::Log10: return planning_node<c::Log10>(child);
    case Kind::Log1p: return planning_node<c::Log1p>(child);
    case Kind::Rint: return planning_node<c::Rint>(child);
    case Kind::Signum: return planning_node<c::Signum>(child);
    case Kind::Sin: return planning_node<c::Sin>(child);
    case Kind::Csc: return planning_node<c::Csc>(child);
    case Kind::Sinh: return planning_node<c::Sinh>(child);
    case Kind::Asinh: return planning_node<c::Asinh>(child);
    case Kind::Sqrt: return planning_node<c::Sqrt>(child);
    case Kind::Tan: return planning_node<c::Tan>(child);
    case Kind::Cot: return planning_node<c::Cot>(child);
    case Kind::Tanh: return planning_node<c::Tanh>(child);
    case Kind::Atanh: return planning_node<c::Atanh>(child);
    case Kind::ToDegrees: return planning_node<c::ToDegrees>(child);
    case Kind::ToRadians: return planning_node<c::ToRadians>(child);
    }
    throw std::invalid_argument("invalid test math kind");
}
auto math(Fixture &f,Kind kind,Expr child){return lemo::bind_native_unary_math(f.connection,raw(kind,std::move(child)));}
std::string oracle_expression(Kind kind){
    // Independent SQL reference: never derive names from the production descriptor.
    switch(kind){
    case Kind::Acos:return "acos(v)";
    case Kind::Asin:return "asin(v)";
    case Kind::Atan:return "atan(v)";
    case Kind::Cbrt:return "cbrt(v)";
    case Kind::Ceil:return "ceil(v)";
    case Kind::Cos:return "cos(v)";
    case Kind::Sec:return "1.0::DOUBLE/cos(v)";
    case Kind::Cosh:return "cosh(v)";
    case Kind::Acosh:return "acosh(v)";
    case Kind::Exp:return "exp(v)";
    case Kind::Expm1:return "expm1(v)";
    case Kind::Floor:return "floor(v)";
    case Kind::Log:return "ln(v)";
    case Kind::Log2:return "log2(v)";
    case Kind::Log10:return "log10(v)";
    case Kind::Log1p:return "log1p(v)";
    case Kind::Rint:return "round_even(v,0)";
    case Kind::Signum:return "sign(v)";
    case Kind::Sin:return "sin(v)";
    case Kind::Csc:return "1.0::DOUBLE/sin(v)";
    case Kind::Sinh:return "sinh(v)";
    case Kind::Asinh:return "asinh(v)";
    case Kind::Sqrt:return "sqrt(v)";
    case Kind::Tan:return "tan(v)";
    case Kind::Cot:return "cot(v)";
    case Kind::Tanh:return "tanh(v)";
    case Kind::Atanh:return "atanh(v)";
    case Kind::ToDegrees:return "degrees(v)";
    case Kind::ToRadians:return "radians(v)";
    }
    throw std::invalid_argument("invalid oracle math kind");
}
void compare(Fixture &f,Kind kind,const std::string &type,const std::vector<std::string> &inputs){
    std::string values="(VALUES ";for(size_t i=0;i<inputs.size();++i){if(i)values+=',';values+="(CAST("+inputs[i]+" AS "+type+"))";}values+=") t(v)";
    auto input=f.connection.Query("SELECT v FROM "+values);check(!input->HasError(),"typed native math fixture");
    auto v=attr("v",true,input->GetTypes()[0]);Plan leaf=planning_node<c::LocalRelation>(Attrs{v});Rows rows;
    for(size_t i=0;i<input->RowCount();++i)rows.push_back({input->Collection().GetValue(0,i)});
    auto expression=math(f,kind,v);auto oracle=f.connection.Query("SELECT "+oracle_expression(kind)+" FROM "+values);oracle->Complete();
    check(expression->resolved()&&expression->nullable(),"bound source unary math facts");
    if(oracle->HasError()){
        bool failed=false;try{execute_branch(f,project(expression,leaf),leaf,rows);}catch(const d::Exception &error){failed=true;check(d::ErrorData(error).Type()==oracle->GetErrorType(),"native math error class matches SQL");}
        check(failed,"native math error is retained");
    }else{
        check(expression->data_type().EqualsIncludingCollation(oracle->GetTypes()[0]),"native math result type matches SQL");
        std::vector<d::Value> expected;for(size_t i=0;i<oracle->RowCount();++i)expected.push_back(oracle->Collection().GetValue(0,i));
        check(same_values(execute_branch(f,project(expression,leaf),leaf,rows),expected),"native math Task values/NULL/duplicates match SQL");
    }
    check(execute_branch(f,project(expression,leaf),leaf,{}).empty(),"empty native math Task");
}
void matrix(Fixture &f){
    for(bool ieee:{true,false}){
        auto setting=f.connection.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"true":"false"));check(!setting->HasError(),"native IEEE setting");
        for(int index=0;index<29;++index){
            const auto kind=static_cast<Kind>(index);auto descriptor=raw(kind,number(1));check(!descriptor->resolved(),"permanent math node exists before native binding");
            for(const auto &type:{"INTEGER","FLOAT","DOUBLE","DECIMAL(9,2)"})compare(f,kind,type,{"1","NULL","1"});
            for(const auto &value:{"0","-1","'NaN'","'Infinity'","'-Infinity'"})compare(f,kind,"DOUBLE",{value});
        }
    }
    auto setting=f.connection.Query("SET ieee_floating_point_ops=true");check(!setting->HasError(),"reset IEEE baseline");
}
class Lookalike final:public c::NativeUnaryMathDefinition{
    using Fields=c::PlanningFields<cppgc::Member<const c::NativeUnaryMathDefinition>>;
    struct GCArgs{Fields fields;};
    friend struct c::NodeFactory<Lookalike>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,e::PlanningBorrow<const c::NativeUnaryMathDefinition> original){
        return {Fields(std::make_tuple(access.member(original)))};
    }
    auto original()const{auto access=e::CurrentAccess::get();return access.local(fields_.get<0>());}
public:
    Lookalike(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:NativeUnaryMathDefinition(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{NativeUnaryMathDefinition::Trace(visitor);fields_.Trace(visitor);}
    Kind kind()const override{return original()->kind();}bool null_intolerant()const override{return original()->null_intolerant();}
    std::vector<c::AnnotatedType> input_types()const override{return original()->input_types();}
    const c::AnnotatedType &result_type()const override{return original()->result_type();}
    const std::string &debug_name()const override{return original()->debug_name();}
    bool deterministic()const override{return original()->deterministic();}bool throwable()const override{return original()->throwable();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}size_t hash_code()const override{return original()->hash_code();}
private:const Fields fields_;
};
void contracts(Fixture &f){
    auto log=planning_node<c::Log>(number(1));check(log->pretty_name()=="ln"&&log->func_name()=="log","source Log alias and Java function names differ");
    check(planning_node<c::Log1p>(number(1))->y_asymptote()==-1&&log->y_asymptote()==0,"source log descriptor asymptotes retained");
    auto rint=planning_node<c::Rint>(number(1));check(rint->pretty_name()=="rint"&&rint->func_name()=="rint","source Rint identity");
    log->set_tag_value(c::UnaryMathExpression::FUNC_ALIAS,std::string("display_alias"));auto bound=lemo::bind_native_unary_math(f.connection,log);
    check(bound->pretty_name()=="display_alias"&&f.compiler.evaluate_constant(bound)==d::Value::DOUBLE(0),"display alias does not redispatch native math");
    auto clone=planning_cast<const c::UnaryMathExpression>(bound->clone());check(clone->binding_matches_input()&&clone->fast_equals(*bound),"math clone retains definition and signature");
    auto stale=planning_cast<const c::UnaryMathExpression>(bound->with_new_children({literal(d::Value::DOUBLE(2))}));check(!stale->binding_matches_input(),"math type change invalidates definition");
    rejects([&]{lemo::restore_native_unary_math(f.connection,*stale);},"valid native definition provider");
    auto fake=planning_node<c::Log>(number(1),planning_node<Lookalike>(bound->function()));rejects([&]{f.compiler.compile(fake);},"valid native definition provider");
    auto variable=attr("variable",true,d::LogicalType::DOUBLE);Plan leaf=planning_node<c::LocalRelation>(Attrs{variable});
    auto nested=math(f,Kind::Sqrt,planning_node<c::If>(c::Literal::true_literal(),variable,literal(d::Value::DOUBLE(1))));
    check(same_values(execute_branch(f,project(nested,leaf),leaf,Rows{{d::Value::DOUBLE(4)}}),{d::Value::DOUBLE(2)}),"math composite child uses actual Task input slot");
    auto interval=literal(f.connection.Query("SELECT INTERVAL '1 day'")->Collection().GetValue(0,0));
    rejects([&]{math(f,Kind::Signum,interval);},"No function matches");
    rejects([&]{math(f,Kind::Sin,literal(d::Value("text")));},"numeric input family");
    Expr frozen;{Fixture producer;frozen=math(producer,Kind::Sec,literal(d::Value::DOUBLE(1)));}
    Fixture consumer;check(frozen->fast_equals(*math(consumer,Kind::Sec,literal(d::Value::DOUBLE(1))))&&d::Value::NotDistinctFrom(consumer.compiler.evaluate_constant(frozen),f.compiler.evaluate_constant(frozen)),"cross-instance composed native math restore");
    auto changed=consumer.connection.Query("SET ieee_floating_point_ops=false");check(!changed->HasError(),"changed IEEE context");
    rejects([&]{consumer.compiler.evaluate_constant(frozen);},"IEEE binding environment changed");
    auto fresh=math(consumer,Kind::Sec,literal(d::Value::DOUBLE(1)));check(!fresh->fast_equals(*frozen),"IEEE configuration participates in definition identity");
    auto reset=consumer.connection.Query("SET ieee_floating_point_ops=true");check(!reset->HasError(),"reset restore IEEE fixture");
    auto dialect=consumer.connection.Query("SET dialect_compatibility_mode='spark'");check(!dialect->HasError(),"math dialect fixture");
    rejects([&]{consumer.compiler.evaluate_constant(frozen);},"binding environment changed");

}
void precise_math(Fixture &f){
    for(auto kind:{Kind::Expm1,Kind::Log1p}){
        for(double input:{1e-20,-1e-20}){
            auto expression=math(f,kind,literal(d::Value::DOUBLE(input)));
            const double actual=f.compiler.evaluate_constant(expression).GetValue<double>();
            check(actual==input,"dedicated native math retains sub-epsilon input");
            auto naive=f.connection.Query(kind==Kind::Expm1?"SELECT exp(1e-20::DOUBLE)-1":"SELECT ln(1+1e-20::DOUBLE)");
            check(!naive->HasError()&&naive->Collection().GetValue(0,0).GetValue<double>()==0,"naive formula loses sub-epsilon input");
        }
        auto zero=f.compiler.evaluate_constant(math(f,kind,literal(d::Value::DOUBLE(-0.0)))).GetValue<double>();
        check(zero==0&&std::signbit(zero),"native precise math preserves negative zero");
        compare(f,kind,"DOUBLE",{"1e-20","-1e-20","NULL","'-0.0'","-1","-1.0000000000000002","-0.9999999999999999"});
        for(bool ieee:{true,false}){
            Expr frozen;
            {Fixture producer;auto set=producer.connection.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"true":"false"));check(!set->HasError(),"producer IEEE setting");
                frozen=math(producer,kind,literal(d::Value::DOUBLE(1e-20)));}
            Fixture consumer;auto set=consumer.connection.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"true":"false"));check(!set->HasError(),"consumer IEEE setting");
            check(consumer.compiler.evaluate_constant(frozen).GetValue<double>()==1e-20,"precise native math restores after producer destruction");
            auto native=consumer.compiler.compile(frozen);auto snapshot=lemo::snapshot_native_expression(consumer.connection,*native);
            check(snapshot.build == lemo::native_engine_build_id, "precise native build identity");
            snapshot.build += "-foreign";
            rejects([&]{lemo::restore_native_expression(consumer.connection,snapshot);},"build mismatch");
            set=consumer.connection.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"false":"true"));check(!set->HasError(),"changed precise IEEE setting");
            rejects([&]{consumer.compiler.evaluate_constant(frozen);},"IEEE binding environment changed");
        }
    }
    auto log1p=[&](double x){return f.compiler.evaluate_constant(math(f,Kind::Log1p,literal(d::Value::DOUBLE(x)))).GetValue<double>();};
    check(std::isinf(log1p(-1))&&log1p(-1)<0,"IEEE log1p asymptote is negative infinity");
    check(std::isnan(log1p(-2)),"IEEE log1p below domain is NaN");
    auto set=f.connection.Query("SET ieee_floating_point_ops=false");check(!set->HasError(),"precise checked IEEE setting");
    for(double input:{-1.0,-2.0}){
        bool failed=false;try{log1p(input);}catch(const d::Exception &error){failed=true;check(d::ErrorData(error).Type()==d::ExceptionType::OUT_OF_RANGE,"checked Log1p uses native domain error class");}
        check(failed,"checked Log1p rejects zero/negative logarithm domain");
    }
    check(std::isfinite(log1p(-0.9999999999999999)),"checked Log1p just above asymptote is finite");
    for(const auto &input:{"-1","-1.0000000000000002","-0.9999999999999999"})compare(f,Kind::Log1p,"DOUBLE",{input});
    set=f.connection.Query("SET ieee_floating_point_ops=true");check(!set->HasError(),"precise reset IEEE setting");
}
void rint_specials(Fixture &f){
    const std::vector<std::string> values{"'-0.0'","'-0.5'","'0.5'","'1.5'","'2.5'","'-1.5'","'-2.5'","'NaN'","'Infinity'","'-Infinity'","'1e300'"};
    for(const auto &input:values){
        auto value=f.connection.Query("SELECT CAST("+input+" AS DOUBLE)")->Collection().GetValue(0,0);
        auto actual=f.compiler.evaluate_constant(math(f,Kind::Rint,literal(value)));
        auto expected=f.connection.Query("SELECT round_even(CAST("+input+" AS DOUBLE),0)")->Collection().GetValue(0,0);
        check(d::Value::NotDistinctFrom(actual,expected),"Rint native tie/nonfinite value");
        if(input=="'-0.0'"||input=="'-0.5'")check(std::signbit(actual.GetValue<double>()),"Rint native negative-zero sign");
    }
    auto expected=f.connection.Query("SELECT round_even(2.5::DOUBLE,0),round(2.5::DOUBLE)");check(expected->Collection().GetValue(0,0)!=expected->Collection().GetValue(1,0),"Rint mapping is not ordinary round");
}
} // namespace

TEST(CatalystUnaryMath, Matrix) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        matrix(f);
    });
    host.close();
}

TEST(CatalystUnaryMath, Contracts) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        contracts(f);
    });
    host.close();
}

TEST(CatalystUnaryMath, PreciseMath) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        precise_math(f);
    });
    host.close();
}

TEST(CatalystUnaryMath, RintSpecials) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        rint_specials(f);
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
