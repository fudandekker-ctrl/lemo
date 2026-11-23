#include "cspark/native_planning/catalyst_math.hpp"
#include <cmath>
#include <duckdb/function/cast/cast_function_set.hpp>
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
enum class Kind { Bin, Hex };
Expr encoding(Fixture &f,Kind kind,Expr child){if(kind==Kind::Bin)return cspark::bind_native_bin(f.connection,std::make_shared<c::Bin>(child));return cspark::bind_native_hex(f.connection,std::make_shared<c::Hex>(child));}
const char *name(Kind kind){return kind==Kind::Bin?"bin":"hex";}
void compare(Fixture &f,Kind kind,const std::string &type,const std::vector<std::string> &inputs){
    std::string values="(VALUES ";for(size_t i=0;i<inputs.size();++i){if(i)values+=',';values+="(CAST("+inputs[i]+" AS "+type+"))";}values+=") t(v)";
    auto input=f.connection.Query("SELECT v FROM "+values);check(!input->HasError(),"encoding input fixture");auto v=attr("v",true,input->GetTypes()[0]);Plan leaf=std::make_shared<c::LocalRelation>(Attrs{v});Rows rows;
    for(size_t i=0;i<input->RowCount();++i)rows.push_back({input->Collection().GetValue(0,i)});
    auto expected=f.connection.Query(std::string("SELECT ")+name(kind)+"(v) FROM "+values);expected->Complete();
    Expr expression;try{expression=encoding(f,kind,v);}catch(const d::Exception &error){check(expected->HasError()&&d::ErrorData(error).Type()==expected->GetErrorType(),"encoding native overload rejection matches SQL");return;}
    check(!expected->HasError(),"encoding admitted native overload");check(expression->data_type().EqualsIncludingCollation(expected->GetTypes()[0]),"encoding native result type");
    std::vector<std::string> result;for(size_t i=0;i<expected->RowCount();++i)result.push_back(expected->Collection().GetValue(0,i).ToString());
    check(execute_branch(f,project(expression,leaf),leaf,rows)==result,"encoding complete Task values/NULL/duplicates");
    check(execute_branch(f,project(expression,leaf),leaf,{}).empty(),"encoding empty Task");
}
void matrix(Fixture &f){
    for(auto kind:{Kind::Bin,Kind::Hex}){
        for(auto type:{"TINYINT","SMALLINT","INTEGER","BIGINT","HUGEINT"})compare(f,kind,type,{"0","1","-1","28","NULL","28"});
        for(auto type:{"UTINYINT","USMALLINT","UINTEGER","UBIGINT","UHUGEINT"})compare(f,kind,type,{"0","1","28","NULL","28"});
        compare(f,kind,"BIGINT",{"'-9223372036854775808'","'9223372036854775807'","-100800200404","100800200404"});
        compare(f,kind,"HUGEINT",{"'-170141183460469231731687303715884105728'","'170141183460469231731687303715884105727'"});
        compare(f,kind,"UHUGEINT",{"'340282366920938463463374607431768211455'"});
        compare(f,kind,"BIGNUM",{"'10000000000000000000000000000000000000000'","'-10000000000000000000000000000000000000000'","NULL"});
        compare(f,kind,"VARCHAR",{"''","'13'","'Spark SQL'","'三重的'","'goo'||chr(0)||'se'","NULL","'Spark SQL'"});
        compare(f,kind,"BLOB",{"unhex('000080ff')","encode('三重的')","''","NULL"});
        for(auto type:{"FLOAT","DOUBLE","DECIMAL(9,2)"})compare(f,kind,type,{"1","NULL"});
    }
}
class Lookalike final:public c::NativeBinHexDefinition{
public:
    explicit Lookalike(std::shared_ptr<const c::NativeBinHexDefinition> original):original_(std::move(original)){}
    c::BinHexKind kind()const override{return original_->kind();}bool null_intolerant()const override{return original_->null_intolerant();}
    std::vector<c::AnnotatedType> input_types()const override{return original_->input_types();}
    const c::AnnotatedType &result_type()const override{return original_->result_type();}
    const std::string &debug_name()const override{return original_->debug_name();}
    bool result_nullable()const override{return original_->result_nullable();}
    bool deterministic()const override{return original_->deterministic();}bool throwable()const override{return original_->throwable();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}size_t hash_code()const override{return original_->hash_code();}
private:const std::shared_ptr<const c::NativeBinHexDefinition> original_;
};
void contracts(Fixture &f){
    c::Origin origin;origin.line=11;auto raw=c::CurrentOrigin::with_origin(origin,[&]{return std::make_shared<c::Hex>(literal(d::Value("Spark SQL")));});
    const c::TreeNodeTag<std::string> tag{"encoding-test"};raw->set_tag_value(tag,std::string("kept"));check(!raw->resolved(),"raw permanent Hex is unresolved");
    auto hex=cspark::bind_native_hex(f.connection,raw);check(hex->origin().line==origin.line&&hex->get_tag_value(tag)==std::optional<std::string>{"kept"},"Hex binding retains Origin/tags");
    check(dynamic_cast<const c::DefaultStringProducingExpression *>(hex.get())&&hex->foldable()&&hex->null_intolerant(),"Hex retains source string result trait");
    check(!hex->nullable()&&hex->data_type()==d::LogicalType::VARCHAR,"direct native Hex result preserves non-NULL input");
    check(f.compiler.evaluate_constant(hex)==d::Value("537061726B2053514C"),"source Hex string example exact bytes");
    check(f.compiler.evaluate_constant(encoding(f,Kind::Hex,literal(d::Value("三重的"))))==d::Value("E4B889E9878DE79A84"),"source Unicode Hex example");
    check(f.compiler.evaluate_constant(encoding(f,Kind::Hex,literal(d::Value::BIGINT(-28))))==d::Value("FFFFFFFFFFFFFFE4"),"source signed-long Hex example");
    check(f.compiler.evaluate_constant(encoding(f,Kind::Bin,literal(d::Value::BIGINT(13))))==d::Value("1101"),"source Bin integer example");
    check(f.compiler.evaluate_constant(encoding(f,Kind::Bin,literal(d::Value("13"))))==d::Value("0011000100110011"),"native Bin string input encodes bytes instead of parsing integer");
    check(f.compiler.evaluate_constant(encoding(f,Kind::Bin,literal(d::Value::HUGEINT(-1))))==d::Value(std::string(128,'1')),"native Bin retains 128-bit integer width");
    check(f.compiler.evaluate_constant(encoding(f,Kind::Hex,literal(d::Value::HUGEINT(-1))))==d::Value(std::string(32,'F')),"native Hex retains 128-bit integer width");
    auto bin=cspark::bind_native_bin(f.connection,std::make_shared<c::Bin>(literal(d::Value("Spark SQL"))));check(dynamic_cast<const c::DefaultStringProducingExpression *>(bin.get()),"Bin source trait identity");
    check(bin->clone()->fast_equals(*bin)&&hex->clone()->fast_equals(*hex),"encoding clone retains definition");
    auto wrong=hex->with_native_definition(bin->function());check(!wrong->binding_matches_input(),"Bin definition cannot be installed on Hex");
    auto stale=std::dynamic_pointer_cast<const c::Hex>(hex->with_new_children({literal(d::Value::BIGINT(13))}));check(!stale->binding_matches_input(),"encoding input type change invalidates signature");rejects([&]{cspark::restore_native_hex(f.connection,*stale);},"valid native definition provider");
    auto fake=std::make_shared<c::Hex>(hex->child(),std::make_shared<Lookalike>(hex->function()));check(fake->binding_matches_input(),"encoding lookalike metadata");rejects([&]{f.compiler.compile(fake);},"valid native definition provider");
    for(auto kind:{Kind::Bin,Kind::Hex}){
        auto variable=attr("v",true,d::LogicalType::VARCHAR);Plan leaf=std::make_shared<c::LocalRelation>(Attrs{variable});
        auto nested=encoding(f,kind,std::make_shared<c::If>(c::Literal::true_literal(),variable,literal(d::Value(""))));
        check(execute_branch(f,project(nested,leaf),leaf,Rows{{d::Value("A")},{d::Value(d::LogicalType::VARCHAR)}})==std::vector<std::string>{kind==Kind::Bin?"01000001":"41","NULL"},"encoding compiles full child expression");
        rejects([&]{encoding(f,kind,literal(d::Value::INTERVAL(0,1,0)));},"input family");
    }
}
bool null_cast(d::Vector &,d::Vector &result,d::idx_t count,d::CastParameters &){result.Reference(d::Value(result.GetType()),d::count_t(count));return true;}
void custom_cast(){
    Fixture f;d::CastFunctionSet::Get(*f.connection.context).RegisterCastFunction(d::LogicalType::INTEGER,d::LogicalType::BIGINT,d::BoundCastInfo(null_cast),1);
    auto a=attr("a",false);Plan leaf=std::make_shared<c::LocalRelation>(Attrs{a});
    for(auto kind:{Kind::Bin,Kind::Hex}){
        auto expression=encoding(f,kind,a);check(expression->nullable(),"encoding native cast may introduce NULL");
        check(execute_branch(f,project(std::make_shared<c::IsNull>(expression),leaf),leaf,Rows{{1}})==std::vector<std::string>{"true"},"custom cast NULL remains observable through encoding Task");
    }
}
void collation_and_folding(Fixture &f){
    for(auto kind:{Kind::Bin,Kind::Hex}){
        for(auto collation:{"","nocase"}){
            auto type=*collation?d::LogicalType::VARCHAR_COLLATION(collation):d::LogicalType::VARCHAR;
            auto v=attr("v",true,type);Plan leaf=std::make_shared<c::LocalRelation>(Attrs{v});auto expression=encoding(f,kind,v);
            std::string input="'Ab'";if(*collation)input+=" COLLATE "+std::string(collation);
            auto expected=f.connection.Query(std::string("SELECT ")+name(kind)+"(v) FROM (VALUES ("+input+"),(NULL)) t(v)");check(!expected->HasError(),"collated SQL encoding fixture");
            check(expression->data_type().EqualsIncludingCollation(expected->GetTypes()[0]),"encoding native result collation matches SQL");
            check(execute_branch(f,project(expression,leaf),leaf,Rows{{d::Value("Ab")},{d::Value(d::LogicalType::VARCHAR)}})==std::vector<std::string>{expected->Collection().GetValue(0,0).ToString(),expected->Collection().GetValue(0,1).ToString()},"encoding collated input preserves native byte semantics");
        }
        auto failing=f.compiler.bind_cast(std::make_shared<c::Cast>(literal(d::Value("bad")),d::LogicalType::BIGINT));
        auto branch=std::make_shared<c::If>(c::Literal::true_literal(),encoding(f,kind,literal(d::Value::BIGINT(28))),encoding(f,kind,failing));
        auto v=attr("v");Plan leaf=std::make_shared<c::LocalRelation>(Attrs{v});auto original=project(branch,leaf);
        c::ConstantFolding fold([&](const Expr &value){return f.compiler.evaluate_for_folding(value);});auto optimized=fold.apply(original);
        check(bool(std::dynamic_pointer_cast<const c::Literal>(value(optimized))),"encoding folds through the source ConstantFolding consumer");
        check(execute_branch(f,original,leaf,Rows{{1}})==execute_branch(f,optimized,leaf,Rows{{1}}),"encoding folding preserves inactive native cast error");
    }
}
void restoration(){
    for(auto kind:{Kind::Bin,Kind::Hex}){
        Expr frozen;{Fixture producer;frozen=encoding(producer,kind,literal(d::Value::BIGINT(-28)));}
        Fixture consumer;auto expected=consumer.compiler.evaluate_constant(encoding(consumer,kind,literal(d::Value::BIGINT(-28))));check(consumer.compiler.evaluate_constant(frozen)==expected,"encoding restores after source instance destruction");
        auto set=consumer.connection.Query("SET ieee_floating_point_ops=false");check(!set->HasError()&&consumer.compiler.evaluate_constant(frozen)==expected,"encoding has no IEEE dependency");
        set=consumer.connection.Query("SET dialect_compatibility_mode='spark'");check(!set->HasError(),"encoding changed dialect");rejects([&]{consumer.compiler.evaluate_constant(frozen);},"binding environment changed");
    }
}
} // namespace
int main(){try{Fixture f;matrix(f);contracts(f);custom_cast();collation_and_folding(f);restoration();std::cout<<"Native Bin/Hex passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
