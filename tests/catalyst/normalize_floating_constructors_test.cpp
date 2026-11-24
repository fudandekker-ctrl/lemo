// Fixed Spark 4.0.1 commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// NormalizeFloatingNumbers.scala and complete NormalizeFloatingPointNumbersSuite.
// Constructor/conditional coverage only; generic complex decomposition remains unsupported.
#include "cspark/catalyst/optimizer/normalize_floating_numbers.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/constraint_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/native_planning/catalyst_normalize_floating.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/spark_task/region.hpp"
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
#include "cspark/execution/planning_heap.hpp"
#include "cspark/native_planning/planning_connection.hpp"
namespace {
namespace c=cspark::catalyst; namespace e=cspark::execution; namespace d=duckdb;
using namespace cspark::catalyst;
template<class T,class... Args> auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
using Native=QualifiedNative<cspark::NativePlanningConnection>;
using NormalizeCallback=decltype(c::NormalizeFloatingNumbersBindings::bind_normalize);
using ComparisonCallback=decltype(c::NormalizeFloatingNumbersBindings::bind_comparison);
using StructCallback=decltype(c::NormalizeFloatingNumbersBindings::bind_named_struct);
using NormalizeNode=PlanningBorrow<const c::NormalizeNaNAndZero>;
using ComparisonNode=PlanningBorrow<const c::BinaryComparison>;
using StructNode=PlanningBorrow<const c::CreateNamedStruct>;
using Expr=c::Expression::Ptr; using Plan=c::LogicalPlan::Ptr;
using Attrs=c::LogicalPlan::Attributes; using Rows=std::vector<std::vector<d::Value>>;
void check(bool condition,const char *message){if(!condition)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *fragment){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(fragment)!=std::string::npos)return;throw;}throw std::runtime_error("expected constructor normalization rejection: "+std::string(fragment));}
auto attr(const char *name,const d::LogicalType &type,bool nullable=true){return make<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return make<c::Literal>(std::move(value));}
auto project(Expr expression,Plan child){return make<c::Project>(c::Project::ProjectList{make<c::Alias>(expression,"result")},std::move(child));}
struct Fixture{d::DuckDB database{nullptr};cspark::NativePlanningConnection lease=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(database));d::Connection &connection=*lease.get();cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};};
class Input final:public e::LeafExecNode{
    using Stored=std::vector<cppgc::Member<const c::Attribute>>;
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<Stored> fields;};friend struct NodeFactory<Input>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attrs output){return {capture_origin(),prepare_children(access,{}),{FieldCodec<Attrs>::store(access,std::move(output))}};}
public:
    Input(PlanningOwnerAccess &access,GCArgs &&args) noexcept:LeafExecNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafExecNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "TransformValuesTaskInput";}std::string arg_string(size_t)const override{return {};}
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
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const cspark::NativeTaskIndexAllocator &allocate){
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

c::NormalizeFloatingNumbersBindings bindings(Fixture &f){
    c::NormalizeFloatingNumbersBindings result;
    result.bind_normalize=closure<NormalizeCallback>(qualify_native(f.lease),[](PlanningOwnerAccess &,const Native &native,const NormalizeNode &node){return cspark::bind_native_normalize_nan_and_zero(*native.get().get(),node);});
    result.bind_named_struct=closure<StructCallback>(qualify_native(f.lease),[](PlanningOwnerAccess &,const Native &native,const StructNode &node){cspark::CatalystExpressionCompiler compiler(*native.get().get(),c::AttributeSeq({}));return compiler.bind_named_struct(node);});
    result.bind_comparison=closure<ComparisonCallback>(qualify_native(f.lease),[](PlanningOwnerAccess &,const Native &native,const ComparisonNode &node){cspark::CatalystExpressionCompiler compiler(*native.get().get(),c::AttributeSeq({}));return compiler.bind_comparison(node);});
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
    auto native=cspark::CatalystExpressionCompiler(f.connection,c::AttributeSeq(attributes)).compile(expression);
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
    check(actual.size()==expected.size(),"constructor native output row count matches independent SQL");
    for(size_t i=0;i<actual.size();++i)check(actual[i].type().EqualsIncludingCollation(expected[i].type())&&d::Value::NotDistinctFrom(actual[i],expected[i]),"constructor native values/types match independent SQL");
}
std::vector<d::Value> check_both(Fixture &f,const Expr &expression,const Attrs &attributes,const Rows &rows,const std::vector<d::Value> &expected){
    same_values(direct(f,expression,attributes,rows),expected);
    auto leaf=make<c::LocalRelation>(attributes);auto actual=execute_branch(f,project(expression,leaf),leaf,rows);same_values(actual,expected);
    check(execute_branch(f,project(expression,leaf),leaf,{}).empty(),"empty Project Task preserves normalized result type");return actual;
}
uint64_t double_bits(double value){uint64_t bits;std::memcpy(&bits,&value,sizeof(bits));return bits;}
double double_from_bits(uint64_t bits){double value;std::memcpy(&value,&bits,sizeof(value));return value;}
std::string canonical(const std::string &value,const std::string &type){return "CASE WHEN isnan("+value+") THEN CAST('NaN' AS "+type+") WHEN "+value+"=CAST(0 AS "+type+") THEN CAST(0 AS "+type+") ELSE "+value+" END";}
class Visits final:public e::PlanningHeapObject{
    using Stored=std::vector<cppgc::Member<const c::Expression>>;
    struct GCArgs{std::tuple<Stored> fields;};friend struct NodeFactory<Visits>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{Stored{}}};}
public:
    Visits(PlanningOwnerAccess &access,GCArgs &&args) noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void append(const Expr &value)const{auto access=CurrentAccess::get();fields_.get<0>().push_back(access.member(value));}
    void clear()const{fields_.get<0>().clear();}
    auto values()const{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
private:mutable PlanningFields<Stored> fields_;
};
using VisitCaptures=std::pair<Native,PlanningBorrow<const Visits>>;
void constructor_contracts(Fixture &f){
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::FLOAT,d::LogicalType::DOUBLE}){
        auto a=attr("a",type),b=attr("b",type,false);auto original=structure(f,a,b);
        auto visits=make<Visits>();auto options=bindings(f);options.bind_normalize=closure<NormalizeCallback>(VisitCaptures{qualify_native(f.lease),visits},[](PlanningOwnerAccess &,const VisitCaptures &captures,const NormalizeNode &node){captures.second->append(node->child());return cspark::bind_native_normalize_nan_and_zero(*captures.first.get().get(),node);});
        auto rule=make<c::NormalizeFloatingNumbers>(options);
        c::Origin origin;origin.line=47;
        original=c::CurrentOrigin::with_origin(origin,[&]{return structure(f,a,b);});
        const c::TreeNodeTag<std::string> tag{"normalize-constructors"};original->set_tag_value(tag,std::string("retained"));original->set_tag_value(c::CreateNamedStruct::FUNC_ALIAS,std::string("named_struct"));
        auto result=cast<const c::CreateNamedStruct>(rule->normalize(original));
        check(result&&result->binding_matches_input()&&result->resolved()&&visits->values()==std::vector<Expr>{a,b},"source struct visits value fields in source order through real native factory");
        check(result->name_exprs()==original->name_exprs()&&normalized(result->val_exprs()[0])->child()==a&&normalized(result->val_exprs()[1])->child()==b,"struct retains original name-expression children");
        check(result->data_type()==original->data_type()&&c::same_type_annotations(result->type_annotations(),original->type_annotations())&&!result->nullable(),"native struct names/types/recursive nullability preserved");
        check(result->origin().line==47&&result->get_tag_value(tag)==std::optional<std::string>{"retained"}&&result->get_tag_value(c::CreateNamedStruct::FUNC_ALIAS)==std::optional<std::string>{"named_struct"},"constructor Origin and all source tags survive native rebinding");
        check(rule->normalize(result)->fast_equals(*result),"constructed struct normalization is source-structurally idempotent");
        auto alias=make<c::Alias>(original,"output");auto alias_result=cast<const c::Alias>(rule->normalize(alias));
        check(alias_result&&alias_result->expr_id()==alias->expr_id()&&alias_result->name()==alias->name(),"Alias identity retained around complex constructor");
        for(bool option:{false,true}){
            visits->clear();auto array=make<c::CreateArray>(c::Expression::Children{a,b},option);
            auto array_result=cast<const c::CreateArray>(rule->normalize(array));
            check(array_result&&array_result->use_string_type_when_empty()==option&&visits->values()==std::vector<Expr>{a,b},"CreateArray preserves captured empty configuration and child normalization order");
            check(array_result->data_type()==array->data_type()&&c::same_type_annotations(array_result->type_annotations(),array->type_annotations()),"array element type/nullability attachment retained");
            visits->clear();auto map=make<c::CreateMap>(c::Expression::Children{a,b,b,a},option);
            auto map_result=cast<const c::CreateMap>(rule->normalize(map));
            check(map_result&&map_result->use_string_type_when_empty()==option&&visits->values()==std::vector<Expr>{a,b,b,a},"source CreateMap recurses all alternating key/value children in order");
            check(map_result->data_type()==map->data_type()&&c::same_type_annotations(map_result->type_annotations(),map->type_annotations()),"map constructor key/value types and recursive attachments retained");
            auto empty_array=make<c::CreateArray>(c::Expression::Children{},option);auto empty_map=make<c::CreateMap>(c::Expression::Children{},option);
            check(rule->normalize(empty_array)==empty_array&&rule->normalize(empty_map)==empty_map,"empty non-floating constructors are true no-ops");
        }
        auto key_only=make<c::CreateMap>(c::Expression::Children{a,literal(d::Value::INTEGER(1))});
        check(rule->normalize(key_only)==key_only,"source type gate does not normalize MAP when only its key type is floating");
        auto nested=structure(f,structure(f,a),literal(d::Value("kept")));auto nested_result=rule->normalize(nested);
        check(nested_result->data_type()==nested->data_type()&&c::same_type_annotations(nested_result->type_annotations(),nested->type_annotations()),"nested constructor preserves source field NULL facts without generic struct decomposition");
    }
}
void conditional_contracts(Fixture &f){
    auto a=attr("a",d::LogicalType::DOUBLE),b=attr("b",d::LogicalType::DOUBLE),predicate=attr("flag",d::LogicalType::BOOLEAN);
    auto first=structure(f,a),second=structure(f,b);auto visits=make<Visits>();auto options=bindings(f);
    options.bind_normalize=closure<NormalizeCallback>(VisitCaptures{qualify_native(f.lease),visits},[](PlanningOwnerAccess &,const VisitCaptures &captures,const NormalizeNode &node){captures.second->append(node->child());return cspark::bind_native_normalize_nan_and_zero(*captures.first.get().get(),node);});auto rule=make<c::NormalizeFloatingNumbers>(options);
    auto source=make<c::If>(predicate,first,second);auto result=cast<const c::If>(rule->normalize(source));
    check(result&&result->predicate()==predicate&&visits->values()==std::vector<Expr>{a,b},"SPARK-32258 If keeps condition and visits true then false results");
    check(normalized(cast<const c::CreateNamedStruct>(result->true_value())->val_exprs()[0])->child()==a,"If true branch constructor recursively normalized");
    visits->clear();auto other=make<c::IsNotNull>(a);
    auto cases=make<c::CaseWhen>(c::CaseWhen::Branches{{predicate,first},{other,second}},first);
    auto case_result=cast<const c::CaseWhen>(rule->normalize(cases));
    check(case_result&&case_result->branches()[0].first==predicate&&case_result->branches()[1].first==other&&visits->values()==std::vector<Expr>{a,b,a},"SPARK-32258 CaseWhen preserves condition order and normalizes value/fallback order only");
    visits->clear();auto nullable=make<c::CaseWhen>(c::CaseWhen::Branches{{predicate,first}});
    auto coalesce=make<c::Coalesce>(c::Expression::Children{nullable,second});auto coalesce_result=cast<const c::Coalesce>(rule->normalize(coalesce));
    check(coalesce_result&&visits->values()==std::vector<Expr>{a,b}&&coalesce_result->nullable()==coalesce->nullable(),"Coalesce keeps left-to-right children and source nullability");
    check(!cast<const c::CaseWhen>(coalesce_result->children()[0])->else_value(),"missing CaseWhen else remains absent, not a generic typed-NULL node");
    visits->clear();auto scalar=make<c::If>(predicate,a,b);auto wrapped=rule->normalize(scalar);
    check(normalized(wrapped)->child()==scalar&&visits->values()==std::vector<Expr>{scalar},"source scalar type branch precedes conditional decomposition");
    auto added=cspark::bind_native_binary_arithmetic(f.connection,make<c::Add>(a,literal(d::Value::DOUBLE(0.2))));
    auto positive=f.compiler.bind_comparison(make<c::GreaterThan>(a,literal(d::Value::DOUBLE(0.1))));
    auto second_positive=f.compiler.bind_comparison(make<c::GreaterThan>(a,literal(d::Value::DOUBLE(0.2))));
    auto source_if=make<c::If>(positive,first,structure(f,added));
    auto source_case=make<c::CaseWhen>(c::CaseWhen::Branches{{positive,first},{second_positive,structure(f,added)}},first);
    auto source_if_result=cast<const c::If>(rule->normalize(source_if));
    check(source_if_result->predicate()==positive&&normalized(cast<const c::CreateNamedStruct>(source_if_result->false_value())->val_exprs()[0])->child()==added,"fixed SPARK-32258 arithmetic result is wrapped as a whole scalar, never algebraically changed");
    auto left=make<c::LocalRelation>(Attrs{a,b,predicate});auto right_key=attr("r",d::LogicalType::DOUBLE);auto right=make<c::LocalRelation>(Attrs{right_key});auto right_struct=structure(f,right_key);
    for(const Expr &key:std::vector<Expr>{source,cases,coalesce,source_if,source_case}){
        auto comparison=f.compiler.bind_comparison(make<c::EqualTo>(key,right_struct));
        auto joined=make<c::Join>(left,right,make<c::Inner>(),comparison);
        auto join_result=cast<const c::Join>(rule->apply(joined));
        check(join_result&&join_result->same_output(*joined)&&join_result->left()==left&&join_result->right()==right,"real Join apply preserves source identity around conditional complex key");
        auto equal=cast<const c::EqualTo>(*join_result->condition());
        check(equal&&equal->binding_matches_input()&&equal->left()->fast_equals(*rule->normalize(key)),"real Join key extraction consumes source constructor/conditional normalizer");
        check(rule->apply(join_result)->fast_equals(*join_result),"source complex Join rewrite is structurally idempotent");
        auto window=make<c::Window>(c::Window::WindowExpressions{},c::Expression::Children{key},c::SortOrder::Ordering{},left);
        auto window_result=cast<const c::Window>(rule->apply(window));
        check(window_result&&window_result->same_output(*window)&&window_result->partition_spec()[0]->fast_equals(*rule->normalize(key)),"logical Window partition consumes same constructor/conditional result; not a WindowExec backend test");
    }
}
void native_values(Fixture &f){
    auto rule=make<c::NormalizeFloatingNumbers>(bindings(f));
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::FLOAT,d::LogicalType::DOUBLE}){
        auto a=attr("a",type),b=attr("b",type),flag=attr("flag",d::LogicalType::BOOLEAN);
        const auto value=[&](double x){return type==d::LogicalType::FLOAT?d::Value::FLOAT(static_cast<float>(x)):d::Value::DOUBLE(x);};
        const auto nan=type==d::LogicalType::FLOAT?d::Value::FLOAT(std::numeric_limits<float>::quiet_NaN()):d::Value::DOUBLE(double_from_bits(0xfff8123456789abcULL));
        const Rows rows{{value(-0.0),nan,d::Value::BOOLEAN(true)},{value(2.0),value(-0.0),d::Value::BOOLEAN(false)},{d::Value(type),value(3.0),d::Value(d::LogicalType::BOOLEAN)}};
        const std::string name=type==d::LogicalType::FLOAT?"FLOAT":"DOUBLE";
        const std::string source="(VALUES (-0.0::"+name+",'NaN'::"+name+",true),(2::"+name+",-0.0::"+name+",false),(NULL::"+name+",3::"+name+",NULL::BOOLEAN)) t(a,b,flag)";
        const auto na=canonical("a",name),nb=canonical("b",name);
        auto first=structure(f,a),second=structure(f,b);
        auto conditional=make<c::If>(flag,first,second);
        auto cases=make<c::CaseWhen>(c::CaseWhen::Branches{{flag,first},{make<c::IsNull>(flag),second}},first);
        auto coalesce=make<c::Coalesce>(c::Expression::Children{make<c::CaseWhen>(c::CaseWhen::Branches{{flag,first}}),second});
        for(const auto &entry:std::vector<std::pair<Expr,std::string>>{
                {structure(f,a,b),"struct_pack(a := "+na+", b := "+nb+")"},
                {make<c::CreateArray>(c::Expression::Children{a,b}),"list_value("+na+","+nb+")"},
                {make<c::CreateMap>(c::Expression::Children{literal(d::Value::INTEGER(7)),a,literal(d::Value::INTEGER(2)),b}),"map(list_value(7,2),list_value("+na+","+nb+"))"},
                {conditional,"CASE WHEN flag THEN struct_pack(a := "+na+") ELSE struct_pack(a := "+nb+") END"},
                {cases,"CASE WHEN flag THEN struct_pack(a := "+na+") WHEN flag IS NULL THEN struct_pack(a := "+nb+") ELSE struct_pack(a := "+na+") END"},
                {coalesce,"coalesce(CASE WHEN flag THEN struct_pack(a := "+na+") END,struct_pack(a := "+nb+"))"}}){
            auto result=rule->normalize(entry.first);
            check(result->data_type()==entry.first->data_type()&&c::same_type_annotations(result->type_annotations(),entry.first->type_annotations()),"constructor native result preserves source type/recursive attachment");
            auto expected=query(f,"SELECT "+entry.second+" FROM "+source);
            auto actual=check_both(f,result,{a,b,flag},rows,expected);
            if(type==d::LogicalType::DOUBLE&&cast<const c::CreateNamedStruct>(result)){
                const auto &fields=d::StructValue::GetChildren(actual[0]);
                check(double_bits(fields[0].GetValue<double>())==0&&double_bits(fields[1].GetValue<double>())==UINT64_C(0x7ff8000000000000),"independent fixed IEEE oracle checks positive zero and Java canonical NaN inside struct");
            }
        }
        auto nested=structure(f,structure(f,a),b);
        check_both(f,rule->normalize(nested),{a,b,flag},rows,query(f,"SELECT struct_pack(a := struct_pack(a := "+na+"), b := "+nb+") FROM "+source));
    }
}
void error_boundaries(Fixture &f){
    auto a=attr("a",d::LogicalType::DOUBLE),b=attr("b",d::LogicalType::DOUBLE);auto original=structure(f,a);auto options=bindings(f);
    auto annotated=a->with_metadata(c::MetadataBuilder().put("comment",std::string("field metadata")).build());
    auto annotated_structure=structure(f,annotated);
    rejects([&]{make<c::NormalizeFloatingNumbers>(options)->normalize(annotated_structure);},"invalid native named struct result");
    auto missing=options;missing.bind_named_struct={};rejects([&]{make<c::NormalizeFloatingNumbers>(missing)->normalize(original);},"requires native named struct binding");
    check(normalized(make<c::NormalizeFloatingNumbers>(missing)->normalize(a))->child()==a,"missing struct binder does not reject unrelated scalar path");
    auto bad=options;bad.bind_named_struct=closure<StructCallback>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const StructNode &)->StructNode{return {};});rejects([&]{make<c::NormalizeFloatingNumbers>(bad)->normalize(original);},"invalid native named struct result");
    bad=options;bad.bind_named_struct=closure<StructCallback>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const StructNode &node)->StructNode{return node;});rejects([&]{make<c::NormalizeFloatingNumbers>(bad)->normalize(original);},"invalid native named struct result");
    bad=options;using WrongCaptures=std::pair<Native,Expr>;bad.bind_named_struct=closure<StructCallback>(WrongCaptures{qualify_native(f.lease),b},[](PlanningOwnerAccess &,const WrongCaptures &captures,const StructNode &){cspark::CatalystExpressionCompiler compiler(*captures.first.get().get(),c::AttributeSeq({}));return compiler.bind_named_struct(make<c::CreateNamedStruct>(c::Expression::Children{literal(d::Value("a")),captures.second}));});rejects([&]{make<c::NormalizeFloatingNumbers>(bad)->normalize(original);},"invalid native named struct result");
    bad=options;bad.bind_named_struct=closure<StructCallback>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const StructNode &)->StructNode{throw std::runtime_error("struct_binding_error_sentinel");});rejects([&]{make<c::NormalizeFloatingNumbers>(bad)->normalize(original);},"struct_binding_error_sentinel");
    auto rule=make<c::NormalizeFloatingNumbers>(options);
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::STRUCT({{"a",d::LogicalType::DOUBLE}}),d::LogicalType::LIST(d::LogicalType::DOUBLE),d::LogicalType::MAP(d::LogicalType::INTEGER,d::LogicalType::DOUBLE)})
        rejects([&]{rule->normalize(attr("generic",type));},"complex floating key is not qualified");
    // SPARK-49863's generic nested attribute and a typed NULL STRUCT are not
    // replaced by the supported constructor-only nullability comparison.
    auto generic_nested=attr("nested",d::LogicalType::STRUCT({{"nested",original->data_type()}}));
    rejects([&]{rule->normalize(generic_nested);},"complex floating key is not qualified");
    auto typed_null=literal(d::Value(original->data_type()));
    rejects([&]{rule->normalize(make<c::If>(literal(d::Value::BOOLEAN(true)),original,typed_null));},"complex floating key is not qualified");
    auto text=attr("text",d::LogicalType::VARCHAR),flag=attr("flag",d::LogicalType::BOOLEAN);
    auto conversion=f.compiler.bind_cast(make<c::Cast>(text,d::LogicalType::DOUBLE));
    auto guarded=make<c::If>(flag,structure(f,a),structure(f,conversion));
    auto normalized_guarded=rule->normalize(guarded);const Attrs attributes{a,text,flag};
    const Rows safe{{d::Value::DOUBLE(-0.0),d::Value("not_a_double"),d::Value::BOOLEAN(true)}};
    check_both(f,normalized_guarded,attributes,safe,query(f,"SELECT struct_pack(a := CAST(0 AS DOUBLE))"));
    const Rows failing{{d::Value::DOUBLE(1),d::Value("not_a_double"),d::Value::BOOLEAN(false)}};
    for(const Expr &expression:std::vector<Expr>{guarded,normalized_guarded}){
        rejects([&]{direct(f,expression,attributes,failing);},"Could not convert string");
        auto leaf=make<c::LocalRelation>(attributes);
        rejects([&]{execute_branch(f,project(expression,leaf),leaf,failing);},"Could not convert string");
    }
}
} // namespace
int main(){try{e::PlanningHeapHost heap;heap.invoke([](PlanningOwnerAccess &){Fixture f;constructor_contracts(f);conditional_contracts(f);native_values(f);error_boundaries(f);std::cout<<"NormalizeFloatingNumbers constructor/conditional structure and native Project Task contracts passed; generic complex decomposition remains unsupported\n";});return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
