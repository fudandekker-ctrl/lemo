#include "cspark/native_planning/catalyst_normalize_floating.hpp"
#include "cspark/execution/planning_heap.hpp"
#include "../planning_fixture.hpp"
#include "cspark/native_planning/catalyst_callable.hpp"
#include "cspark/catalyst/expressions/apply_function_expression.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_transaction.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/transaction/meta_transaction.hpp>
#include <cstring>
#include <cstdint>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>


#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/spark_task/region.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace e=cspark::execution;namespace d=duckdb;
using cspark::test::planning_node;
using cspark::test::planning_cast;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected NormalizeNaNAndZero rejection: "+std::string(message));}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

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
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(size_t)const override{return {};}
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
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const cspark::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

std::vector<d::Value> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(Inputs::Bindings{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;cspark::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    cspark::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=cspark::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    f.connection.context->RunFunctionInTransaction([&]{
        d::MemoryStream stream;d::BinarySerializer::Serialize(*native,stream);stream.Rewind();
        d::bound_parameter_map_t parameters;native=d::BinaryDeserializer::Deserialize<d::LogicalOperator>(stream,*f.connection.context,parameters);native->ResolveOperatorTypes();
    });
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<d::Value> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i));return values;
}


// Source: Spark 4.0.1 NormalizeFloatingNumbers.scala:166-235. Java Float.NaN
// and Double.NaN have these fixed canonical bits; expected values do not use
// the normalizer under test or floating equality (which cannot distinguish -0).
template<class Number,class Bits> Number from_bits(Bits bits) {
    static_assert(sizeof(Number)==sizeof(Bits),"floating bit width");
    Number number;std::memcpy(&number,&bits,sizeof(number));return number;
}
template<class Bits,class Number> Bits bits_of(Number number) {
    static_assert(sizeof(Number)==sizeof(Bits),"floating bit width");
    Bits bits;std::memcpy(&bits,&number,sizeof(bits));return bits;
}
template<class Number> d::Value floating(Number number);
template<> d::Value floating(float number){return d::Value::FLOAT(number);}
template<> d::Value floating(double number){return d::Value::DOUBLE(number);}
using FloatCase=std::pair<uint32_t,uint32_t>;
using DoubleCase=std::pair<uint64_t,uint64_t>;
const std::vector<FloatCase> float_cases{
    {0x7fc00000U,0x7fc00000U},{0xffc00000U,0x7fc00000U},
    {0x7fc01234U,0x7fc00000U},{0xffc05678U,0x7fc00000U},
    {0x7f800001U,0x7fc00000U},{0xff800001U,0x7fc00000U},
    {0x00000000U,0x00000000U},{0x80000000U,0x00000000U},
    {0x00000001U,0x00000001U},{0x80000001U,0x80000001U},
    {0x007fffffU,0x007fffffU},{0x807fffffU,0x807fffffU},
    {0x00800000U,0x00800000U},{0x80800000U,0x80800000U},
    {0x3f800000U,0x3f800000U},{0xbf800000U,0xbf800000U},
    {0x7f7fffffU,0x7f7fffffU},{0xff7fffffU,0xff7fffffU},
    {0x7f800000U,0x7f800000U},{0xff800000U,0xff800000U}};
const std::vector<DoubleCase> double_cases{
    {0x7ff8000000000000ULL,0x7ff8000000000000ULL},{0xfff8000000000000ULL,0x7ff8000000000000ULL},
    {0x7ff8123456789abcULL,0x7ff8000000000000ULL},{0xfff8abcdef012345ULL,0x7ff8000000000000ULL},
    {0x7ff0000000000001ULL,0x7ff8000000000000ULL},{0xfff0000000000001ULL,0x7ff8000000000000ULL},
    {0x0000000000000000ULL,0x0000000000000000ULL},{0x8000000000000000ULL,0x0000000000000000ULL},
    {0x0000000000000001ULL,0x0000000000000001ULL},{0x8000000000000001ULL,0x8000000000000001ULL},
    {0x000fffffffffffffULL,0x000fffffffffffffULL},{0x800fffffffffffffULL,0x800fffffffffffffULL},
    {0x0010000000000000ULL,0x0010000000000000ULL},{0x8010000000000000ULL,0x8010000000000000ULL},
    {0x3ff0000000000000ULL,0x3ff0000000000000ULL},{0xbff0000000000000ULL,0xbff0000000000000ULL},
    {0x7fefffffffffffffULL,0x7fefffffffffffffULL},{0xffefffffffffffffULL,0xffefffffffffffffULL},
    {0x7ff0000000000000ULL,0x7ff0000000000000ULL},{0xfff0000000000000ULL,0xfff0000000000000ULL}};
auto bind_normalizer(Fixture &f,Expr child){return cspark::bind_native_normalize_nan_and_zero(f.connection,planning_node<c::NormalizeNaNAndZero>(std::move(child)));}
std::vector<d::Value> execute_expression(Fixture &f,const Expr &expression,const Attrs &attributes,const Rows &rows){
    cspark::CatalystExpressionCompiler compiler(f.connection,c::AttributeSeq(attributes));
    auto native=compiler.compile(expression);d::vector<d::LogicalType> types;
    for(const auto &a:attributes)types.push_back(a->data_type());
    d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),types);
    for(size_t row=0;row<rows.size();++row)for(size_t column=0;column<attributes.size();++column)input.SetValue(column,row,rows[row][column]);
    input.SetChildCardinality(rows.size());std::vector<d::Value> values;
    f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*native);d::Vector output(expression->data_type());executor.ExecuteExpression(input,output);for(d::idx_t i=0;i<rows.size();++i)values.push_back(output.GetValue(i));});
    return values;
}
template<class Number,class Bits> void expect_bits(const std::vector<d::Value> &values,const std::vector<std::pair<Bits,Bits>> &cases,const d::LogicalType &type){
    check(values.size()==cases.size()+1,"all IEEE cases plus NULL returned");
    for(size_t i=0;i<cases.size();++i){
        check(!values[i].IsNull()&&values[i].type().EqualsIncludingCollation(type),"normalizer preserves exact floating result type");
        check(bits_of<Bits>(values[i].template GetValue<Number>())==cases[i].second,"normalizer exact Java canonical NaN/positive zero/preserved IEEE bits");
    }
    check(values.back().IsNull()&&values.back().type().EqualsIncludingCollation(type),"normalizer preserves typed NULL");
}
template<class Number,class Bits> void bit_matrix(Fixture &f,const d::LogicalType &type,const std::vector<std::pair<Bits,Bits>> &cases){
    auto a=attr("input",true,type);Plan leaf=planning_node<c::LocalRelation>(Attrs{a});Rows rows;
    for(const auto &entry:cases)rows.push_back({floating(from_bits<Number>(entry.first))});
    rows.push_back({d::Value(type)});auto expression=bind_normalizer(f,a);
    expect_bits<Number>(execute_expression(f,expression,{a},rows),cases,type);
    expect_bits<Number>(execute_branch(f,project(expression,leaf),leaf,rows),cases,type);
    check(execute_branch(f,project(expression,leaf),leaf,{}).empty(),"normalizer empty native Task");
    for(const auto &entry:cases){auto constant=bind_normalizer(f,literal(floating(from_bits<Number>(entry.first))));check(constant->foldable(),"normalizer deterministic literal foldability");check(bits_of<Bits>(f.compiler.evaluate_constant(constant).template GetValue<Number>())==entry.second,"native constant evaluator preserves source IEEE contract");}
}
class ForeignDefinition final:public c::NativeNormalizeNaNAndZeroDefinition{
    using Fields=c::PlanningFields<cppgc::Member<const c::NativeNormalizeNaNAndZeroDefinition>>;
    struct GCArgs{Fields fields;};
    friend struct c::NodeFactory<ForeignDefinition>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,c::NormalizeNaNAndZero::Definition original){
        return {Fields(std::make_tuple(access.member(original)))};
    }
    auto original()const{auto access=e::CurrentAccess::get();return access.local(fields_.get<0>());}
public:
    ForeignDefinition(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:NativeNormalizeNaNAndZeroDefinition(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{NativeNormalizeNaNAndZeroDefinition::Trace(visitor);fields_.Trace(visitor);}
    std::vector<c::AnnotatedType> input_types()const override{return original()->input_types();}
    const c::AnnotatedType &result_type()const override{return original()->result_type();}
    const std::string &debug_name()const override{return original()->debug_name();}
    bool result_nullable()const override{return original()->result_nullable();}
    bool deterministic()const override{return original()->deterministic();}
    bool throwable()const override{return original()->throwable();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}
    size_t hash_code()const override{return original()->hash_code();}
private:const Fields fields_;
};
void contracts(Fixture &f){
    c::Origin origin; origin.line=29;
    auto child=attr("origin",true,d::LogicalType::DOUBLE);
    auto raw=c::CurrentOrigin::with_origin(origin,[&]{return planning_node<c::NormalizeNaNAndZero>(child);});
    const c::TreeNodeTag<std::string> tag{"normalizer-origin"};raw->set_tag_value(tag,std::string("preserved"));
    auto stamped=cspark::bind_native_normalize_nan_and_zero(f.connection,raw);
    check(stamped->origin().line==29 && stamped->child()==child &&
        stamped->get_tag_value(tag)==std::optional<std::string>{"preserved"},"native binding preserves source origin/tag/child");

    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::FLOAT,d::LogicalType::DOUBLE})for(bool nullable:{true,false}){
        auto a=attr("a",nullable,type);auto expression=bind_normalizer(f,a);
        check(expression->data_type().EqualsIncludingCollation(type)&&expression->nullable()==nullable,"source result type and child nullability");
        check(expression->binding_matches_input()&&expression->deterministic()&&!expression->foldable(),"bound attribute normalizer facts");
        check(expression->clone()->fast_equals(*expression),"clone retains qualified definition");
        auto stale=planning_cast<const c::NormalizeNaNAndZero>(expression->with_new_children({attr("different_type",nullable,type==d::LogicalType::FLOAT?d::LogicalType::DOUBLE:d::LogicalType::FLOAT)}));
        check(!stale->binding_matches_input(),"different floating input type invalidates binding");
        rejects([&]{cspark::restore_native_normalize_nan_and_zero(f.connection,*stale);},"valid native definition provider");
        auto rebound=bind_normalizer(f,stale->child());check(rebound->binding_matches_input(),"explicit fresh type binding succeeds");
        auto foreign=planning_node<c::NormalizeNaNAndZero>(a,planning_node<ForeignDefinition>(expression->function()));
        check(foreign->binding_matches_input(),"foreign provider advertises identical public facts");
        rejects([&]{cspark::restore_native_normalize_nan_and_zero(f.connection,*foreign);},"valid native definition provider");
        cspark::CatalystExpressionCompiler compiler(f.connection,c::AttributeSeq({a}));
        rejects([&]{compiler.compile(planning_node<c::NormalizeNaNAndZero>(a));},"requires a resolved expression");
        rejects([&]{compiler.compile(foreign);},"valid native definition provider");
        auto alias_type=type.WithAlias("normalize_unsupported_alias");
        rejects([&]{bind_normalizer(f,attr("aliased_type",true,alias_type));},"plain FLOAT or DOUBLE");
        check(!c::TypeAnnotations::native_empty(type),"plain floating types have no scalar annotation tree");
        const auto list_type=d::LogicalType::LIST(type);
        auto annotations=c::TypeAnnotations::collection(list_type,false);
        auto annotated=planning_node<c::AttributeReference>("annotated",list_type,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},annotations);
        rejects([&]{bind_normalizer(f,annotated);},"plain FLOAT or DOUBLE");
        auto annotated_stale=planning_node<c::NormalizeNaNAndZero>(annotated,expression->function());
        check(!annotated_stale->binding_matches_input(),"planning annotations invalidate old native qualification");
        rejects([&]{cspark::restore_native_normalize_nan_and_zero(f.connection,*annotated_stale);},"valid native definition provider");
    }
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::INTEGER,d::LogicalType::DECIMAL(12,2),d::LogicalType::VARCHAR,d::LogicalType::BOOLEAN}){
        auto unbound=planning_node<c::NormalizeNaNAndZero>(attr("invalid",true,type));
        check(!unbound->check_input_data_types().is_success(),"source accepts FLOAT/DOUBLE only");
        rejects([&]{cspark::bind_native_normalize_nan_and_zero(f.connection,unbound);},"plain FLOAT or DOUBLE");
    }
}
void restore_in_new_instance(){
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::FLOAT,d::LogicalType::DOUBLE}){
        auto a=attr("a",true,type);Plan leaf=planning_node<c::LocalRelation>(Attrs{a});
        e::PlanningBorrow<const c::NormalizeNaNAndZero> frozen;
        {Fixture producer;frozen=bind_normalizer(producer,a);}
        Fixture consumer;Rows rows=type==d::LogicalType::FLOAT?Rows{{floating(from_bits<float>(uint32_t{0xffc01234}))},{floating(from_bits<float>(uint32_t{0x80000000}))},{d::Value(type)}}:Rows{{floating(from_bits<double>(uint64_t{0xfff8000012345678ULL}))},{floating(from_bits<double>(uint64_t{0x8000000000000000ULL}))},{d::Value(type)}};
        for(int pass=0;pass<2;++pass){auto actual=execute_branch(consumer,project(frozen,leaf),leaf,rows);check(actual.size()==3&&actual[2].IsNull(),"cross-instance normalizer restores typed NULL");if(type==d::LogicalType::FLOAT){check(bits_of<uint32_t>(actual[0].GetValue<float>())==0x7fc00000U&&bits_of<uint32_t>(actual[1].GetValue<float>())==0,"cross-instance float canonical bits");}else{check(bits_of<uint64_t>(actual[0].GetValue<double>())==0x7ff8000000000000ULL&&bits_of<uint64_t>(actual[1].GetValue<double>())==0,"cross-instance double canonical bits");}}
        check(!consumer.connection.Query("SET dialect_compatibility_mode='spark'")->HasError(),"dialect drift fixture");
        rejects([&]{cspark::restore_native_normalize_nan_and_zero(consumer.connection,*frozen);},"native binding environment changed");
        auto fresh=bind_normalizer(consumer,a);check(bool(cspark::restore_native_normalize_nan_and_zero(consumer.connection,*fresh)),"fresh same-type binding repairs changed environment");
    }
}
void register_probe(Fixture &f,d::ScalarFunction function){
    f.connection.context->RunFunctionInTransaction([&]{d::CreateScalarFunctionInfo info(std::move(function));info.SetSchema(d::Identifier("main"));info.internal=true;auto &database=d::DatabaseInstance::GetDatabase(*f.connection.context);auto &catalog=d::Catalog::GetSystemCatalog(database);auto transaction=d::CatalogTransaction::GetSystemTransaction(database);catalog.CreateFunction(transaction,info);});
}
void child_execution(Fixture &f){
    // A genuine test-worker native function, registered exactly as in
    // like_simplification_qualification_test.cpp, is a real Catalyst child.
    // Both Task serialization and ExpressionExecutor must execute it once.
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::FLOAT,d::LogicalType::DOUBLE}){
        int64_t calls=0;const bool is_float=type==d::LogicalType::FLOAT;
        const std::string name=is_float?"normalize_float_probe":"normalize_double_probe";
        d::ScalarFunction probe(d::Identifier(name),d::vector<d::LogicalType>{},type,[&](d::DataChunk &input,d::ExpressionState &,d::Vector &output){for(d::idx_t i=0;i<input.size();++i){const auto index=calls++;if(index%3==2)output.SetValue(i,d::Value(type));else if(is_float)output.SetValue(i,floating(from_bits<float>(index%3==0?uint32_t{0x80000000}:uint32_t{0xffc01234})));else output.SetValue(i,floating(from_bits<double>(index%3==0?uint64_t{0x8000000000000000ULL}:uint64_t{0xfff812345678abcdULL})));}});probe.SetVolatile();probe.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);register_probe(f,std::move(probe));
        auto definition=cspark::bind_native_scalar_function(f.connection,"main",name,{});
        auto child=planning_node<c::ApplyFunctionExpression>(definition,c::Expression::Children{});auto expression=bind_normalizer(f,child);
        check(!expression->deterministic()&&!expression->foldable(),"normalizer exposes real native child volatility");
        auto unused=attr("unused");Plan leaf=planning_node<c::LocalRelation>(Attrs{unused});Rows rows(7,std::vector<d::Value>{d::Value::INTEGER(1)});
        for(bool task:{false,true}){calls=0;auto values=task?execute_branch(f,project(expression,leaf),leaf,rows):execute_expression(f,expression,{unused},rows);check(calls==7&&values.size()==7,"volatile child once per row through native executor and serialized Task");for(size_t i=0;i<values.size();++i){check(values[i].IsNull()==(i%3==2),"volatile native child NULL propagates");if(values[i].IsNull())continue;if(is_float)check(bits_of<uint32_t>(values[i].GetValue<float>())==(i%3==0?0U:0x7fc00000U),"volatile float canonical result");else check(bits_of<uint64_t>(values[i].GetValue<double>())==(i%3==0?0ULL:0x7ff8000000000000ULL),"volatile double canonical result");}}
        const auto error_name=name+"_error";int64_t error_calls=0;
        d::ScalarFunction fallible(d::Identifier(error_name),d::vector<d::LogicalType>{},type,[&](d::DataChunk &input,d::ExpressionState &,d::Vector &output){for(d::idx_t i=0;i<input.size();++i){if(++error_calls==3)throw std::runtime_error("normalize_child_failure");output.SetValue(i,is_float?d::Value::FLOAT(-0.0f):d::Value::DOUBLE(-0.0));}});fallible.SetVolatile();fallible.SetFallible();register_probe(f,std::move(fallible));
        auto error_definition=cspark::bind_native_scalar_function(f.connection,"main",error_name,{});
        auto failing=bind_normalizer(f,planning_node<c::ApplyFunctionExpression>(error_definition,c::Expression::Children{}));check(failing->throwable(),"fallible native child remains throwable");
        for(bool task:{false,true}){error_calls=0;rejects([&]{if(task)execute_branch(f,project(failing,leaf),leaf,rows);else execute_expression(f,failing,{unused},rows);},"normalize_child_failure");check(error_calls==3,"normalizer neither repeats nor swallows fallible child failure");}
    }
}
} // namespace
int main(){try{e::PlanningHeapHost host;host.invoke([](e::PlanningOwnerAccess &){Fixture f;bit_matrix<float>(f,d::LogicalType::FLOAT,float_cases);bit_matrix<double>(f,d::LogicalType::DOUBLE,double_cases);contracts(f);restore_in_new_instance();child_execution(f);});host.close();std::cout<<"NormalizeNaNAndZero native IEEE/Task contracts passed\n";return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
