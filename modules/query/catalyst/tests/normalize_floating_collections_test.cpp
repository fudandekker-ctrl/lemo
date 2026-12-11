// Fixed Spark 4.0.1 commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// NormalizeFloatingNumbers.scala and complete NormalizeFloatingPointNumbersSuite.
// Generic LIST/MAP normalization; generic STRUCT needs separate decomposition
// qualification. The source-only proof fixture below does not install it in production.
// Owner-local adaptation of the original WIP. Native Cast probe domain carries
// explicit conservative native_empty target facts; raw collection UDFs remain rejected.
#include "lemo/catalyst/optimizer/normalize_floating_numbers.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/native_planning/catalyst_normalize_floating.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include <cstring>
#include <cstdint>
#include <limits>
#include <iostream>
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_transaction.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
namespace {
namespace c=lemo::catalyst; namespace e=lemo::execution; namespace d=duckdb;
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
using Native=QualifiedNative<lemo::NativePlanningConnection>;
using NormalizeCallback=decltype(c::NormalizeFloatingNumbersBindings::bind_normalize);
using ComparisonCallback=decltype(c::NormalizeFloatingNumbersBindings::bind_comparison);
using StructCallback=decltype(c::NormalizeFloatingNumbersBindings::bind_named_struct);
using NormalizeNode=PlanningBorrow<const c::NormalizeNaNAndZero>;
using ComparisonNode=PlanningBorrow<const c::BinaryComparison>;
using StructNode=PlanningBorrow<const c::CreateNamedStruct>;
using Expr=c::Expression::Ptr; using Plan=c::LogicalPlan::Ptr;
using Attrs=c::LogicalPlan::Attributes; using Rows=std::vector<std::vector<d::Value>>;
void check(bool condition,const char *message){if(!condition)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *fragment){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(fragment)!=std::string::npos)return;throw;}throw std::runtime_error("expected collection normalization rejection: "+std::string(fragment));}
auto attr(const char *name,const d::LogicalType &type,bool nullable=true){return make<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return make<c::Literal>(std::move(value));}
auto project(Expr expression,Plan child){return make<c::Project>(c::Project::ProjectList{make<c::Alias>(expression,"result")},std::move(child));}
struct Fixture{d::DuckDB database{nullptr};lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));d::Connection &connection=*lease.get();lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};};
class Input final:public e::LeafExecNode{
    using Stored=std::vector<cppgc::Member<const c::Attribute>>;
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<Stored> fields;};friend struct NodeFactory<Input>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attrs output){return {capture_origin(),prepare_children(access,{}),{FieldCodec<Attrs>::store(access,std::move(output))}};}
public:
    Input(PlanningOwnerAccess &access,GCArgs &&args) noexcept:LeafExecNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafExecNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "TransformValuesTaskInput";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return make<Input>(output());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output()==static_cast<const Input&>(other).output();}
    size_t parameter_hash()const override{return output().size();}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:PlanningFields<Stored> fields_;
};
class Inputs final:public e::SparkStrategy{
    using Bindings=std::vector<std::pair<Plan,e::SparkPlan::Ptr>>;
    using Stored=std::vector<std::pair<cppgc::Member<const c::LogicalPlan>,cppgc::Member<const e::SparkPlan>>>;
    struct GCArgs{std::tuple<Stored> fields;};friend struct NodeFactory<Inputs>;
    static GCArgs prepare(PlanningOwnerAccess &access,Bindings bindings){return {{FieldCodec<Bindings>::store(access,std::move(bindings))}};}
public:
    Inputs(PlanningOwnerAccess &access,GCArgs &&args) noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SparkStrategy::Trace(v);fields_.Trace(v);}
    Candidates apply(const Plan &logical)const override{auto access=CurrentAccess::get();for(const auto &binding:FieldRead<Stored>::read(access,fields_.get<0>()))if(binding.first==logical)return {binding.second};return {};}
private:PlanningFields<Stored> fields_;
};
class Planner final:public e::SparkPlanner{
    using Stored=std::vector<cppgc::Member<const c::GenericStrategy<e::SparkPlan>>>;
    struct GCArgs{std::tuple<Stored> fields;};friend struct NodeFactory<Planner>;
    static GCArgs prepare(PlanningOwnerAccess &access,std::vector<StrategyPtr> configured){return {{FieldCodec<std::vector<StrategyPtr>>::store(access,std::move(configured))}};}
public:
    Planner(PlanningOwnerAccess &access,GCArgs &&args) noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SparkPlanner::Trace(v);fields_.Trace(v);}
    std::vector<StrategyPtr> strategies()const override{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
private:PlanningFields<Stored> fields_;
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const lemo::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

std::vector<d::Value> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=make<Input>(leaf->output());auto inputs=make<Inputs>(std::vector<std::pair<Plan,e::SparkPlan::Ptr>>{{leaf,input_plan}});
    auto planner=make<Planner>(std::vector<e::SparkPlanner::StrategyPtr>{inputs,make<e::BasicOperators>()});auto prepared=make<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    f.connection.context->RunFunctionInTransaction([&]{
        d::MemoryStream stream;d::BinarySerializer::Serialize(*native,stream);stream.Rewind();
        d::bound_parameter_map_t parameters;native=d::BinaryDeserializer::Deserialize<d::LogicalOperator>(stream,*f.connection.context,parameters);native->ResolveOperatorTypes();
    });
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<d::Value> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i));return values;
}

c::NormalizeFloatingNumbersBindings bindings(Fixture &f){
    c::NormalizeFloatingNumbersBindings result;
    result.bind_normalize=closure<NormalizeCallback>(qualify_native(f.lease),[](PlanningOwnerAccess &,const Native &native,const NormalizeNode &node){return lemo::bind_native_normalize_nan_and_zero(*native.get().get(),node);});
    result.bind_named_struct=closure<StructCallback>(qualify_native(f.lease),[](PlanningOwnerAccess &,const Native &native,const StructNode &node){lemo::CatalystExpressionCompiler compiler(*native.get().get(),c::AttributeSeq({}));return compiler.bind_named_struct(node);});
    result.bind_comparison=closure<ComparisonCallback>(qualify_native(f.lease),[](PlanningOwnerAccess &,const Native &native,const ComparisonNode &node){lemo::CatalystExpressionCompiler compiler(*native.get().get(),c::AttributeSeq({}));return compiler.bind_comparison(node);});
    result.default_literal=closure<c::DefaultLiteralFactory>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &key)->PlanningBorrow<const c::Literal>{
        if(key->data_type()==d::LogicalType::FLOAT)return make<c::Literal>(d::Value::FLOAT(0.0f));
        if(key->data_type()==d::LogicalType::DOUBLE)return make<c::Literal>(d::Value::DOUBLE(0.0));
        throw std::invalid_argument("fixture default outside scalar floating domain");
    });
    return result;
}
auto structure(Fixture &f,Expr first,Expr second={}){
    c::Expression::Children fields{literal(d::Value("a")),std::move(first)};
    if(second){fields.push_back(literal(d::Value("b")));fields.push_back(std::move(second));}
    return f.compiler.bind_named_struct(make<c::CreateNamedStruct>(std::move(fields)));
}
PlanningBorrow<const c::NormalizeNaNAndZero> normalized(const Expr &expression){
    auto marker=cast<const c::KnownFloatingPointNormalized>(expression);
    check(bool(marker),"source Known marker wraps scalar normalizer");
    auto node=cast<const c::NormalizeNaNAndZero>(marker->child());
    check(node&&node->binding_matches_input(),"source scalar uses actual native definition");return node;
}
std::vector<d::Value> direct(Fixture &f,const Expr &expression,const Attrs &attributes,const Rows &rows){
    auto native=lemo::CatalystExpressionCompiler(f.connection,c::AttributeSeq(attributes)).compile(expression);
    d::vector<d::LogicalType> types;for(const auto &a:attributes)types.push_back(a->data_type());
    d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),types);
    for(size_t i=0;i<rows.size();++i)for(size_t j=0;j<attributes.size();++j)input.SetValue(j,i,rows[i][j]);
    input.SetChildCardinality(rows.size());std::vector<d::Value> values;
    f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*native);d::Vector output(expression->data_type());executor.ExecuteExpression(input,output);for(d::idx_t i=0;i<rows.size();++i)values.push_back(output.GetValue(i));});return values;
}
std::vector<d::Value> query(Fixture &f,const std::string &sql){
    auto result=f.connection.Query(sql);result->Complete();if(result->HasError())result->ThrowError();
    std::vector<d::Value> values;for(d::idx_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i));return values;
}
void same_values(const std::vector<d::Value> &actual,const std::vector<d::Value> &expected){
    check(actual.size()==expected.size(),"collection native output row count matches expected values");
    for(size_t i=0;i<actual.size();++i)check(actual[i].type().EqualsIncludingCollation(expected[i].type())&&d::Value::NotDistinctFrom(actual[i],expected[i]),"collection native values/types match independent expectations");
}
std::vector<d::Value> check_both(Fixture &f,const Expr &expression,const Attrs &attributes,const Rows &rows,const std::vector<d::Value> &expected){
    same_values(direct(f,expression,attributes,rows),expected);
    auto leaf=make<c::LocalRelation>(attributes);auto actual=execute_branch(f,project(expression,leaf),leaf,rows);same_values(actual,expected);
    check(execute_branch(f,project(expression,leaf),leaf,{}).empty(),"empty Project Task preserves normalized result type");return actual;
}
uint64_t double_bits(double value){uint64_t bits;std::memcpy(&bits,&value,sizeof(bits));return bits;}
double double_from_bits(uint64_t bits){double value;std::memcpy(&value,&bits,sizeof(value));return value;}
std::string canonical(const std::string &value,const std::string &type){return "CASE WHEN isnan("+value+") THEN CAST('NaN' AS "+type+") WHEN "+value+"=CAST(0 AS "+type+") THEN CAST(0 AS "+type+") ELSE "+value+" END";}

template<class T,class Bits>T from_bits(Bits bits){T value;static_assert(sizeof(value)==sizeof(bits));std::memcpy(&value,&bits,sizeof(value));return value;}
template<class Bits,class T>Bits bits_of(T value){Bits bits;static_assert(sizeof(value)==sizeof(bits));std::memcpy(&bits,&value,sizeof(bits));return bits;}
d::Value floating(const d::LogicalType &type,double value){return type==d::LogicalType::FLOAT?d::Value::FLOAT(static_cast<float>(value)):d::Value::DOUBLE(value);}
d::Value collection_list(const d::LogicalType &type,d::vector<d::Value> values){return d::Value::LIST(type,std::move(values));}
d::Value collection_map(const d::LogicalType &key,const d::LogicalType &value,d::vector<d::Value> keys,d::vector<d::Value> values){return d::Value::MAP(key,value,std::move(keys),std::move(values));}
Expr unwrap(const Expr &expression){auto known=cast<const c::KnownFloatingPointNormalized>(expression);check(bool(known),"collection is wrapped in source Known marker");return known->child();}
void structural(Fixture &f){
    auto rule=make<c::NormalizeFloatingNumbers>(bindings(f));
    for(const auto &leaf_type:std::vector<d::LogicalType>{d::LogicalType::FLOAT,d::LogicalType::DOUBLE})for(bool contains_null:{true,false}){
        const auto list_type=d::LogicalType::LIST(leaf_type),map_type=d::LogicalType::MAP(d::LogicalType::INTEGER,leaf_type);
        auto list_facts=c::TypeAnnotations::collection(list_type,contains_null);
        auto map_facts=c::TypeAnnotations::map(map_type,contains_null);
        auto list_input=attr("list",list_type,false)->with_type_annotations(list_facts);
        auto map_input=attr("map",map_type,true)->with_type_annotations(map_facts);
        c::Origin origin;origin.line=31;
        list_input=c::CurrentOrigin::with_origin(origin,[&]{return make<c::AttributeReference>("list",list_type,false)->with_type_annotations(list_facts);});
        const c::TreeNodeTag<std::string> tag{"normalize-collections"};list_input->set_tag_value(tag,std::string("preserved"));
        auto list_result=rule->normalize(list_input);auto array=cast<const c::ArrayTransform>(unwrap(list_result));
        check(array&&array->argument()==list_input&&array->element_variable()->data_type()==leaf_type&&array->element_variable()->nullable()==contains_null,"source array typed lambda and child identity");
        check(normalized(cast<const c::LambdaFunction>(array->function())->function())->child()==array->element_variable(),"array scalar body normalizes its actual typed element");
        check(!list_result->nullable()&&list_result->data_type()==list_type&&c::same_type_annotations(list_result->type_annotations(),list_facts),"array exact output type/NULL/annotations");
        check(list_result->origin().line==31&&array->origin().line==31&&list_result->get_tag_value(tag)==std::optional<std::string>{"preserved"}&&array->get_tag_value(tag)==std::optional<std::string>{"preserved"},"array outer marker and HOF retain Origin/tag");
        auto map_result=rule->normalize(map_input);auto transform=cast<const c::TransformValues>(unwrap(map_result));
        check(transform&&transform->argument()==map_input&&transform->key_variable()->name()=="arg"&&transform->value_variable()->name()=="arg"&&transform->key_variable()->expr_id()!=transform->value_variable()->expr_id(),"source internal Map variables share name but retain different complete identities");
        check(transform->key_variable()->nullable()==contains_null&&transform->value_variable()->nullable()==contains_null,"optimizer preserves source containsNull on both internal Map variables");
        check(normalized(cast<const c::LambdaFunction>(transform->function())->function())->child()==transform->value_variable(),"generic map normalizes only typed values");
        check(map_result->nullable()&&map_result->data_type()==map_type&&c::same_type_annotations(map_result->type_annotations(),map_facts),"map exact type and recursive NULL attachments");
        check(rule->normalize(list_result)==list_result&&rule->normalize(map_result)==map_result,"Known root ensures source idempotence");
        auto alias=make<c::Alias>(map_input,"named_map");auto rewritten=cast<const c::Alias>(rule->normalize(alias));
        check(rewritten&&rewritten->expr_id()==alias->expr_id()&&rewritten->name()==alias->name(),"Alias keeps output identity around generic collection");
    }
    auto integers=attr("plain",d::LogicalType::LIST(d::LogicalType::INTEGER));check(rule->normalize(integers)==integers,"nonfloating list is a source no-op");
    auto key_only=attr("key_only",d::LogicalType::MAP(d::LogicalType::DOUBLE,d::LogicalType::INTEGER));check(rule->normalize(key_only)==key_only,"floating MAP keys alone do not trigger source normalization");
}
void native_collections(Fixture &f){
    auto rule=make<c::NormalizeFloatingNumbers>(bindings(f));
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::FLOAT,d::LogicalType::DOUBLE}){
        const auto nan=type==d::LogicalType::FLOAT?d::Value::FLOAT(from_bits<float>(uint32_t{0xffc01234})):d::Value::DOUBLE(from_bits<double>(uint64_t{0xfff812345678abcd}));
        auto list_type=d::LogicalType::LIST(type),map_type=d::LogicalType::MAP(d::LogicalType::DOUBLE,type);
        auto l=attr("l",list_type),m=attr("m",map_type);const auto negative_zero=d::Value::DOUBLE(-0.0),key_nan=d::Value::DOUBLE(from_bits<double>(uint64_t{0xfff8123412341234}));
        auto list=collection_list(type,{floating(type,-0.0),nan,d::Value(type),floating(type,7.0)});
        auto map=collection_map(d::LogicalType::DOUBLE,type,{negative_zero,key_nan},{floating(type,-0.0),nan});
        const Rows list_rows{{list},{collection_list(type,{})},{d::Value(list_type)}},map_rows{{map},{collection_map(d::LogicalType::DOUBLE,type,{},{})},{d::Value(map_type)}};
        const std::string name=type==d::LogicalType::FLOAT?"FLOAT":"DOUBLE";
        const auto cl=canonical("x",name),cm=canonical("e.value",name);
        auto list_expected=query(f,"SELECT list_transform(l,lambda x: "+cl+") FROM (VALUES (list_value('-0.0'::"+name+",'NaN'::"+name+",NULL::"+name+",7::"+name+")),([]::"+name+"[]),(NULL::"+name+"[])) t(l)");
        auto list_actual=check_both(f,rule->normalize(l),{l},list_rows,list_expected);
        const auto &elements=d::ListValue::GetChildren(list_actual[0]);
        if(type==d::LogicalType::FLOAT)check(bits_of<uint32_t>(elements[0].GetValue<float>())==0&&bits_of<uint32_t>(elements[1].GetValue<float>())==0x7fc00000U,"list float canonical IEEE bits");
        else check(bits_of<uint64_t>(elements[0].GetValue<double>())==0&&bits_of<uint64_t>(elements[1].GetValue<double>())==UINT64_C(0x7ff8000000000000),"list double canonical IEEE bits");
        auto map_expected=query(f,"SELECT map_from_entries(list_transform(map_entries(m),lambda e: struct_pack(key := e.key,value := "+cm+"))) FROM (VALUES (map(list_value('-0.0'::DOUBLE,'NaN'::DOUBLE),list_value('-0.0'::"+name+",'NaN'::"+name+"))),(map([]::DOUBLE[],[]::"+name+"[])),(NULL::MAP(DOUBLE,"+name+"))) t(m)");
        auto map_actual=check_both(f,rule->normalize(m),{m},map_rows,map_expected);
        const auto &entries=d::MapValue::GetChildren(map_actual[0]);check(entries.size()==2,"map entry count/order retained");
        check(bits_of<uint64_t>(d::StructValue::GetChildren(entries[0])[0].GetValue<double>())==UINT64_C(0x8000000000000000)&&bits_of<uint64_t>(d::StructValue::GetChildren(entries[1])[0].GetValue<double>())==UINT64_C(0xfff8123412341234),"generic MAP retains original zero/NaN key bits");
        const auto &first=d::StructValue::GetChildren(entries[0])[1],&second=d::StructValue::GetChildren(entries[1])[1];
        if(type==d::LogicalType::FLOAT)check(bits_of<uint32_t>(first.GetValue<float>())==0&&bits_of<uint32_t>(second.GetValue<float>())==0x7fc00000U,"map float values canonical bits");
        else check(bits_of<uint64_t>(first.GetValue<double>())==0&&bits_of<uint64_t>(second.GetValue<double>())==UINT64_C(0x7ff8000000000000),"map double values canonical bits");
        auto nullable_map=collection_map(d::LogicalType::INTEGER,type,{1,2},{d::Value(type),nan});const auto nullable_type=nullable_map.type();auto n=attr("n",nullable_type);
        check_both(f,rule->normalize(n),{n},{{nullable_map}},{collection_map(d::LogicalType::INTEGER,type,{1,2},{d::Value(type),floating(type,std::numeric_limits<double>::quiet_NaN())})});
    }
}
void nested(Fixture &f){
    auto rule=make<c::NormalizeFloatingNumbers>(bindings(f));const d::LogicalType leaf=d::LogicalType::DOUBLE;
    const auto list_type=d::LogicalType::LIST(leaf),map_type=d::LogicalType::MAP(d::LogicalType::INTEGER,leaf);
    const auto list_map_type=d::LogicalType::LIST(map_type),map_list_type=d::LogicalType::MAP(d::LogicalType::INTEGER,list_type);
    auto a=attr("a",list_map_type),b=attr("b",map_list_type);const auto nil=d::Value(leaf),nan=d::Value::DOUBLE(from_bits<double>(UINT64_C(0xfff8123412341234)));
    auto inner=collection_map(d::LogicalType::INTEGER,leaf,{1,2},{d::Value::DOUBLE(-0.0),nan});
    auto list_map=collection_list(map_type,{inner,d::Value(map_type),collection_map(d::LogicalType::INTEGER,leaf,{},{})});
    auto normalized_inner=collection_map(d::LogicalType::INTEGER,leaf,{1,2},{d::Value::DOUBLE(0.0),d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN())});
    check_both(f,rule->normalize(a),{a},{{list_map}},{collection_list(map_type,{normalized_inner,d::Value(map_type),collection_map(d::LogicalType::INTEGER,leaf,{},{})})});
    auto map_list=collection_map(d::LogicalType::INTEGER,list_type,{1,2,3},{collection_list(leaf,{d::Value::DOUBLE(-0.0),nan,nil}),d::Value(list_type),collection_list(leaf,{})});
    auto normalized_list=collection_list(leaf,{d::Value::DOUBLE(0.0),d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()),nil});
    check_both(f,rule->normalize(b),{b},{{map_list}},{collection_map(d::LogicalType::INTEGER,list_type,{1,2,3},{normalized_list,d::Value(list_type),collection_list(leaf,{})})});
}
// Independent expected shape: fixed NormalizeFloatingNumbers.scala generic
// Struct branch and NormalizeFloatingPointNumbersSuite SPARK-49863. This is a
// planning fixture, not evidence for native repeated-evaluation qualification.
void generic_struct_source(Fixture &f) {
    auto options=bindings(f);
    using Proof=decltype(options.qualify_struct_decomposition);
    options.qualify_struct_decomposition=closure<Proof>(std::tuple<>{},
        [](PlanningOwnerAccess &,const std::tuple<> &,const Expr &input) {
            return input->resolved() && input->deterministic() && !input->throwable() && bool(input->type_annotations());
        });
    const auto rule=make<c::NormalizeFloatingNumbers>(options);
    const auto type=d::LogicalType::STRUCT({{"floating",d::LogicalType::DOUBLE},{"integer",d::LogicalType::INTEGER}});
    const auto facts=c::TypeAnnotations::struct_type(type,{
        {"floating",d::LogicalType::DOUBLE,false,{},{}},{"integer",d::LogicalType::INTEGER,false,{},{}}});
    for (bool nullable:{false,true}) {
        const auto input=make<c::AttributeReference>("record",type,nullable,c::Metadata{},
            c::ExprId::new_expr_id(),std::vector<std::string>{},facts);
        const c::TreeNodeTag<std::string> tag{"generic-struct-source"};input->set_tag_value(tag,std::string("retained"));
        const auto result=cast<const c::KnownFloatingPointNormalized>(rule->normalize(input));
        check(result && result->nullable()==nullable && result->data_type().EqualsIncludingCollation(type),
            "generic Struct normalization preserves native layout and parent NULL contract");
        Expr body=result->child();
        if (nullable) {
            const auto guard=cast<const c::If>(body);
            const auto predicate=guard?cast<const c::IsNull>(guard->predicate()):PlanningBorrow<const c::IsNull>{};
            check(predicate && predicate->child()==input,
                "nullable generic Struct uses the original input NULL guard");
            const auto null=cast<const c::Literal>(guard->true_value());
            check(null && null->value().IsNull() && null->data_type().EqualsIncludingCollation(type),
                "generic Struct NULL branch is typed as the rebuilt Struct");
            body=guard->false_value();
        } else check(!cast<const c::If>(body),"non-NULL generic Struct must not acquire an If and weaker NULL facts");
        const auto structure=cast<const c::CreateNamedStruct>(body);
        check(structure && structure->binding_matches_input() && structure->resolved(),
            "generic Struct reconstruction has an actual native named-struct binding");
        const auto fields=structure->val_exprs();
        const auto floating=cast<const c::KnownFloatingPointNormalized>(fields[0]);
        const auto primitive=floating?cast<const c::NormalizeNaNAndZero>(floating->child()):NormalizeNode{};
        const auto selected=primitive?cast<const c::GetStructField>(primitive->child()):PlanningBorrow<const c::GetStructField>{};
        const auto integer=cast<const c::GetStructField>(fields[1]);
        check(selected && selected->child()==input && selected->ordinal()==0 &&
              integer && integer->child()==input && integer->ordinal()==1,
            "generic Struct recursively normalizes only floating fields and retains field positions");
        check(structure->names()==std::vector<std::optional<std::string>>({std::string("floating"),std::string("integer")}),
            "generic Struct keeps original field names and order");
        if (!nullable) check(!structure->type_annotations()->fields()[0].nullable &&
            !structure->type_annotations()->fields()[1].nullable,"non-NULL Struct fields retain their original non-NULL facts");
        check(result->get_tag_value(tag)==std::optional<std::string>{"retained"} && rule->normalize(result)==result,
            "generic Struct retains tags and Known-root idempotence");
    }
    const auto outer_type=d::LogicalType::STRUCT({{"inner",type}});
    const auto outer_facts=c::TypeAnnotations::struct_type(outer_type,{{"inner",type,false,{},facts}});
    const auto outer=make<c::AttributeReference>("nested",outer_type,false,c::Metadata{},
        c::ExprId::new_expr_id(),std::vector<std::string>{},outer_facts);
    const auto nested=rule->normalize(outer);
    check(nested->exists([](const Expr &node){return bool(cast<const c::NormalizeNaNAndZero>(node));}),
        "generic nested Struct recursively reaches the floating field");
    check(!nested->exists([](const Expr &node){return bool(cast<const c::If>(node));}),
        "SPARK-49863 non-NULL nested Struct must not acquire nullable If branches");
    const auto collection_type=d::LogicalType::LIST(type);
    const auto nullable_fields=c::TypeAnnotations::struct_type(type,{
        {"floating",d::LogicalType::DOUBLE,true,{},{}},{"integer",d::LogicalType::INTEGER,true,{},{}}});
    const auto collection_facts=c::TypeAnnotations::collection(collection_type,true,nullable_fields);
    const auto records=make<c::AttributeReference>("records",collection_type,true,c::Metadata{},
        c::ExprId::new_expr_id(),std::vector<std::string>{},collection_facts);
    const auto collection=rule->normalize(records);
    const auto transform=cast<const c::ArrayTransform>(cast<const c::KnownFloatingPointNormalized>(collection)->child());
    check(transform && cast<const c::KnownFloatingPointNormalized>(cast<const c::LambdaFunction>(transform->function())->function()),
        "generic LIST recursion retains a normalized Struct lambda body");
    const auto unknown_records=make<c::AttributeReference>("unknown_records",collection_type,true,c::Metadata{},
        c::ExprId::new_expr_id(),std::vector<std::string>{},
        std::optional<c::TypeAnnotationsPtr>{c::TypeAnnotationsPtr{}});
    rejects([&]{rule->normalize(unknown_records);},"complex floating key is not qualified");
    // Independent adapter boundary: nullable Struct input widens field NULL
    // facts in the source algorithm. Existing exact collection annotations have
    // not been qualified to admit that changed domain; keep it explicit.
    const auto strict_records=make<c::AttributeReference>("strict_records",collection_type,true,c::Metadata{},
        c::ExprId::new_expr_id(),std::vector<std::string>{},
        c::TypeAnnotations::collection(collection_type,true,facts));
    rejects([&]{rule->normalize(strict_records);},"collection result does not preserve");
    const auto map_type=d::LogicalType::MAP(d::LogicalType::INTEGER,type);
    const auto strict_map=make<c::AttributeReference>("strict_values",map_type,true,c::Metadata{},
        c::ExprId::new_expr_id(),std::vector<std::string>{},c::TypeAnnotations::map(map_type,true,{},facts));
    rejects([&]{rule->normalize(strict_map);},"collection result does not preserve");
    options.qualify_struct_decomposition=closure<Proof>(std::tuple<>{},
        [](PlanningOwnerAccess &,const std::tuple<> &,const Expr &){return false;});
    rejects([&]{make<c::NormalizeFloatingNumbers>(options)->normalize(outer);},"complex floating key is not qualified");
}
void rejections_and_constructor_difference(Fixture &f){
    auto rule=make<c::NormalizeFloatingNumbers>(bindings(f));const auto list_type=d::LogicalType::LIST(d::LogicalType::DOUBLE),map_type=d::LogicalType::MAP(d::LogicalType::INTEGER,d::LogicalType::DOUBLE);
    auto unknown=make<c::AttributeReference>("unknown",list_type,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},std::optional<c::TypeAnnotationsPtr>{c::TypeAnnotationsPtr{}});
    rejects([&]{rule->normalize(unknown);},"collection result does not preserve");
    auto unknown_map=make<c::AttributeReference>("unknown_map",map_type,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},std::optional<c::TypeAnnotationsPtr>{c::TypeAnnotationsPtr{}});
    rejects([&]{rule->normalize(unknown_map);},"collection result does not preserve");
    auto fixed=attr("fixed",d::LogicalType::ARRAY(d::LogicalType::DOUBLE,2));rejects([&]{rule->normalize(fixed);},"complex floating key is not qualified");
    const auto structure_type=d::LogicalType::STRUCT({{"f",d::LogicalType::DOUBLE}});auto structure_input=attr("structure",structure_type);rejects([&]{rule->normalize(structure_input);},"complex floating key is not qualified");
    auto list_struct=attr("list_struct",d::LogicalType::LIST(structure_type));rejects([&]{rule->normalize(list_struct);},"complex floating key is not qualified");
    auto float_key=attr("float_key",d::LogicalType::DOUBLE),float_value=attr("float_value",d::LogicalType::DOUBLE);
    auto constructor=make<c::CreateMap>(c::Expression::Children{float_key,float_value});auto rebuilt=cast<const c::CreateMap>(rule->normalize(constructor));
    check(rebuilt&&normalized(rebuilt->children()[0])->child()==float_key&&normalized(rebuilt->children()[1])->child()==float_value,"source CreateMap constructor visits all children when value type needs normalization, unlike generic MAP value-only branch");
    auto no_values=make<c::CreateMap>(c::Expression::Children{float_key,literal(d::Value::INTEGER(1))});check(rule->normalize(no_values)==no_values,"source value-only needNormalize gate also precedes constructors");
}
void recovery(){
    const auto type=d::LogicalType::LIST(d::LogicalType::DOUBLE);
    lemo::NativeExpressionSnapshot snapshot;std::weak_ptr<d::Connection> source_connection;
    {
        e::PlanningHeapHost producer_owner;
        producer_owner.invoke([&](PlanningOwnerAccess &){
            Fixture producer;source_connection=producer.lease.get();auto a=attr("a",type);
            auto expression=make<c::NormalizeFloatingNumbers>(bindings(producer))->normalize(a);
            auto native=lemo::CatalystExpressionCompiler(producer.connection,c::AttributeSeq({a})).compile(expression);
            snapshot=lemo::snapshot_native_expression(producer.connection,*native);
        });
        producer_owner.collect();producer_owner.close();
    }
    check(source_connection.expired(),"sealed collection snapshot does not retain its source engine or planning graph");
    e::PlanningHeapHost consumer_owner;
    consumer_owner.invoke([&](PlanningOwnerAccess &){
        Fixture f;auto restored=lemo::restore_native_expression(f.connection,snapshot);
        d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{type});
        input.SetValue(0,0,collection_list(d::LogicalType::DOUBLE,{d::Value::DOUBLE(-0.0),d::Value(d::LogicalType::DOUBLE)}));input.SetChildCardinality(1);
        f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*restored);d::Vector output(type);executor.ExecuteExpression(input,output);const auto value=output.GetValue(0);const auto &values=d::ListValue::GetChildren(value);check(bits_of<uint64_t>(values[0].GetValue<double>())==0&&values[1].IsNull(),"collection snapshot survives original engine and node destruction");});
        Fixture drift;check(!drift.connection.Query("SET dialect_compatibility_mode='spark'")->HasError(),"dialect fixture");
        rejects([&]{lemo::restore_native_expression(drift.connection,snapshot);},"native semantic expression dialect mismatch");
    });
}
void register_probe(Fixture &f,d::ScalarFunction function){f.connection.context->RunFunctionInTransaction([&]{d::CreateScalarFunctionInfo info(std::move(function));info.SetSchema(d::Identifier("main"));info.internal=true;auto &database=d::DatabaseInstance::GetDatabase(*f.connection.context);auto &catalog=d::Catalog::GetSystemCatalog(database);auto transaction=d::CatalogTransaction::GetSystemTransaction(database);catalog.CreateFunction(transaction,info);});}
void evaluation_counts(Fixture &f){
    auto rule=make<c::NormalizeFloatingNumbers>(bindings(f));auto unused=attr("unused",d::LogicalType::INTEGER);const Attrs attributes{unused};const Rows rows{{1},{1},{1},{1}};
    for(bool is_map:{false,true}){
        const auto type=is_map?d::LogicalType::MAP(d::LogicalType::INTEGER,d::LogicalType::DOUBLE):d::LogicalType::LIST(d::LogicalType::DOUBLE);int64_t calls=0;bool fail=false;
        const auto name=is_map?"normalize_map_input_probe":"normalize_list_input_probe";
        d::ScalarFunction probe(name,d::vector<d::LogicalType>{},type,[&](d::DataChunk &input,d::ExpressionState &,d::Vector &output){for(d::idx_t i=0;i<input.size();++i){const auto n=calls++;if(fail)throw std::runtime_error("normalize_collection_input_error");if(n%4==1)output.SetValue(i,d::Value(type));else if(is_map)output.SetValue(i,n%4==2?collection_map(d::LogicalType::INTEGER,d::LogicalType::DOUBLE,{},{}):collection_map(d::LogicalType::INTEGER,d::LogicalType::DOUBLE,{1,2},{d::Value::DOUBLE(-0.0),d::Value(d::LogicalType::DOUBLE)}));else output.SetValue(i,n%4==2?collection_list(d::LogicalType::DOUBLE,{}):collection_list(d::LogicalType::DOUBLE,{d::Value::DOUBLE(-0.0),d::Value(d::LogicalType::DOUBLE)}));}});
        probe.SetVolatile();probe.SetFallible();probe.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);register_probe(f,std::move(probe));
        auto definition=lemo::bind_native_scalar_function(f.connection,"main",name,{});auto child=make<c::ApplyFunctionExpression>(definition,c::Expression::Children{});
        check(!child->type_annotations(),"unqualified scalar function collections do not advertise schema attachments");rejects([&]{rule->normalize(child);},"collection result does not preserve");
        // An actual engine-bound same-type Cast establishes only native_empty
        // target facts (no nested NOT NULL proof); this is not a fake provider.
        auto cast=f.compiler.bind_cast(make<c::Cast>(child,type,c::CastMode::Native,std::nullopt,c::TypeAnnotations::native_empty(type)));
        auto expression=rule->normalize(cast);check(!expression->deterministic()&&expression->throwable(),"normalization retains real volatile/fallible collection traits");
        const auto good=is_map?collection_map(d::LogicalType::INTEGER,d::LogicalType::DOUBLE,{1,2},{d::Value::DOUBLE(0.0),d::Value(d::LogicalType::DOUBLE)}):collection_list(d::LogicalType::DOUBLE,{d::Value::DOUBLE(0.0),d::Value(d::LogicalType::DOUBLE)});
        const auto empty=is_map?collection_map(d::LogicalType::INTEGER,d::LogicalType::DOUBLE,{},{}):collection_list(d::LogicalType::DOUBLE,{});
        for(bool task:{false,true}){calls=0;std::vector<d::Value> actual;
            if(task){auto leaf=make<c::LocalRelation>(attributes);actual=execute_branch(f,project(expression,leaf),leaf,rows);}else actual=direct(f,expression,attributes,rows);
            same_values(actual,{good,d::Value(type),empty,good});check(calls==4,"generic collection argument executes exactly once per input row");
            calls=0;fail=true;rejects([&]{if(task){auto leaf=make<c::LocalRelation>(attributes);execute_branch(f,project(expression,leaf),leaf,rows);}else direct(f,expression,attributes,rows);},"normalize_collection_input_error");check(calls==1,"first collection child error propagates without retry");fail=false;
        }
    }
}
} // namespace
int main(){try{e::PlanningHeapHost heap;heap.invoke([](PlanningOwnerAccess &){Fixture f;structural(f);native_collections(f);nested(f);generic_struct_source(f);rejections_and_constructor_difference(f);evaluation_counts(f);std::cout<<"Generic LIST/MAP normalization source/metadata/native/Task contracts passed\n";});recovery();return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
