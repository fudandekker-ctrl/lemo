#include "cspark/native_planning/catalyst_math.hpp"
#include <cmath>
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




using Kind=c::UnaryMathKind;
std::shared_ptr<const c::UnaryMathExpression> raw(Kind kind,Expr child){
    switch(kind){
    case Kind::Acos: return std::make_shared<c::Acos>(child);
    case Kind::Asin: return std::make_shared<c::Asin>(child);
    case Kind::Atan: return std::make_shared<c::Atan>(child);
    case Kind::Cbrt: return std::make_shared<c::Cbrt>(child);
    case Kind::Ceil: return std::make_shared<c::Ceil>(child);
    case Kind::Cos: return std::make_shared<c::Cos>(child);
    case Kind::Sec: return std::make_shared<c::Sec>(child);
    case Kind::Cosh: return std::make_shared<c::Cosh>(child);
    case Kind::Acosh: return std::make_shared<c::Acosh>(child);
    case Kind::Exp: return std::make_shared<c::Exp>(child);
    case Kind::Expm1: return std::make_shared<c::Expm1>(child);
    case Kind::Floor: return std::make_shared<c::Floor>(child);
    case Kind::Log: return std::make_shared<c::Log>(child);
    case Kind::Log2: return std::make_shared<c::Log2>(child);
    case Kind::Log10: return std::make_shared<c::Log10>(child);
    case Kind::Log1p: return std::make_shared<c::Log1p>(child);
    case Kind::Rint: return std::make_shared<c::Rint>(child);
    case Kind::Signum: return std::make_shared<c::Signum>(child);
    case Kind::Sin: return std::make_shared<c::Sin>(child);
    case Kind::Csc: return std::make_shared<c::Csc>(child);
    case Kind::Sinh: return std::make_shared<c::Sinh>(child);
    case Kind::Asinh: return std::make_shared<c::Asinh>(child);
    case Kind::Sqrt: return std::make_shared<c::Sqrt>(child);
    case Kind::Tan: return std::make_shared<c::Tan>(child);
    case Kind::Cot: return std::make_shared<c::Cot>(child);
    case Kind::Tanh: return std::make_shared<c::Tanh>(child);
    case Kind::Atanh: return std::make_shared<c::Atanh>(child);
    case Kind::ToDegrees: return std::make_shared<c::ToDegrees>(child);
    case Kind::ToRadians: return std::make_shared<c::ToRadians>(child);
    }
    throw std::invalid_argument("invalid test math kind");
}
auto math(Fixture &f,Kind kind,Expr child){return cspark::bind_native_unary_math(f.connection,raw(kind,std::move(child)));}
std::string oracle_expression(Kind kind){
    if(kind==Kind::Sec)return "1.0::DOUBLE/cos(v)";
    if(kind==Kind::Csc)return "1.0::DOUBLE/sin(v)";
    if(kind==Kind::Rint)return "round_even(v,0)";
    std::string name=c::unary_math_source_name(kind);for(auto &ch:name)if(ch>='A'&&ch<='Z')ch=static_cast<char>(ch+('a'-'A'));
    if(kind==Kind::Log)name="ln";if(kind==Kind::Signum)name="sign";
    return name+"(v)";
}
void compare(Fixture &f,Kind kind,const std::string &type,const std::vector<std::string> &inputs){
    std::string values="(VALUES ";for(size_t i=0;i<inputs.size();++i){if(i)values+=',';values+="(CAST("+inputs[i]+" AS "+type+"))";}values+=") t(v)";
    auto input=f.connection.Query("SELECT v FROM "+values);check(!input->HasError(),"typed native math fixture");
    auto v=attr("v",true,input->GetTypes()[0]);Plan leaf=std::make_shared<c::LocalRelation>(Attrs{v});Rows rows;
    for(size_t i=0;i<input->RowCount();++i)rows.push_back({input->Collection().GetValue(0,i)});
    auto expression=math(f,kind,v);auto oracle=f.connection.Query("SELECT "+oracle_expression(kind)+" FROM "+values);oracle->Complete();
    check(expression->resolved()&&expression->nullable(),"bound source unary math facts");
    if(oracle->HasError()){
        bool failed=false;try{execute_branch(f,project(expression,leaf),leaf,rows);}catch(const d::Exception &error){failed=true;check(d::ErrorData(error).Type()==oracle->GetErrorType(),"native math error class matches SQL");}
        check(failed,"native math error is retained");
    }else{
        check(expression->data_type().EqualsIncludingCollation(oracle->GetTypes()[0]),"native math result type matches SQL");
        std::vector<std::string> expected;for(size_t i=0;i<oracle->RowCount();++i)expected.push_back(oracle->Collection().GetValue(0,i).ToString());
        check(execute_branch(f,project(expression,leaf),leaf,rows)==expected,"native math Task values/NULL/duplicates match SQL");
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
public:
    explicit Lookalike(std::shared_ptr<const c::NativeUnaryMathDefinition> original):original_(std::move(original)){}
    Kind kind()const override{return original_->kind();}bool null_intolerant()const override{return original_->null_intolerant();}
    std::vector<c::AnnotatedType> input_types()const override{return original_->input_types();}
    const c::AnnotatedType &result_type()const override{return original_->result_type();}
    const std::string &debug_name()const override{return original_->debug_name();}
    bool deterministic()const override{return original_->deterministic();}bool throwable()const override{return original_->throwable();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}size_t hash_code()const override{return original_->hash_code();}
private:const std::shared_ptr<const c::NativeUnaryMathDefinition> original_;
};
void contracts(Fixture &f){
    auto log=std::make_shared<c::Log>(number(1));check(log->pretty_name()=="ln"&&log->func_name()=="log","source Log alias and Java function names differ");
    check(std::make_shared<c::Log1p>(number(1))->y_asymptote()==-1&&log->y_asymptote()==0,"source log descriptor asymptotes retained");
    auto rint=std::make_shared<c::Rint>(number(1));check(rint->pretty_name()=="rint"&&rint->func_name()=="rint","source Rint identity");
    log->set_tag_value(c::UnaryMathExpression::FUNC_ALIAS,std::string("display_alias"));auto bound=cspark::bind_native_unary_math(f.connection,log);
    check(bound->pretty_name()=="display_alias"&&f.compiler.evaluate_constant(bound)==d::Value::DOUBLE(0),"display alias does not redispatch native math");
    auto clone=std::dynamic_pointer_cast<const c::UnaryMathExpression>(bound->clone());check(clone->binding_matches_input()&&clone->fast_equals(*bound),"math clone retains definition and signature");
    auto stale=std::dynamic_pointer_cast<const c::UnaryMathExpression>(bound->with_new_children({literal(d::Value::DOUBLE(2))}));check(!stale->binding_matches_input(),"math type change invalidates definition");
    rejects([&]{cspark::restore_native_unary_math(f.connection,*stale);},"valid native definition provider");
    auto fake=std::make_shared<c::Log>(number(1),std::make_shared<Lookalike>(bound->function()));rejects([&]{f.compiler.compile(fake);},"valid native definition provider");
    auto variable=attr("variable",true,d::LogicalType::DOUBLE);Plan leaf=std::make_shared<c::LocalRelation>(Attrs{variable});
    auto nested=math(f,Kind::Sqrt,std::make_shared<c::If>(c::Literal::true_literal(),variable,literal(d::Value::DOUBLE(1))));
    check(execute_branch(f,project(nested,leaf),leaf,Rows{{d::Value::DOUBLE(4)}})==std::vector<std::string>{d::Value::DOUBLE(2).ToString()},"math composite child uses actual Task input slot");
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
            auto native=consumer.compiler.compile(frozen);auto snapshot=cspark::snapshot_native_expression(consumer.connection,*native);
            check(snapshot.build.find("cspark-native-20")!=std::string::npos,"precise native build identity");
            snapshot.build.replace(snapshot.build.find("cspark-native-20"),std::string("cspark-native-20").size(),"cspark-native-14");
            rejects([&]{cspark::restore_native_expression(consumer.connection,snapshot);},"build mismatch");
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
int main(){try{Fixture f;matrix(f);contracts(f);precise_math(f);rint_specials(f);std::cout<<"Native unary math family passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
