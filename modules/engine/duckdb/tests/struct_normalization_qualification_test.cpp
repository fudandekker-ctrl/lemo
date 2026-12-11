#include "lemo/catalyst/optimizer/normalize_floating_numbers.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/catalyst_normalize_floating.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_transaction.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/transaction/meta_transaction.hpp>
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include <cstring>
#include <cstdint>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>


#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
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
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected NormalizeNaNAndZero rejection: "+std::string(message));}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return make<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return make<c::Literal>(std::move(value));}
auto project(Expr value,Plan child){return make<c::Project>(c::Project::ProjectList{make<c::Alias>(value,"result")},child);}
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


// Fixed Spark NormalizeFloatingNumbers.scala generic StructType branch:
// normalize(GetStructField(expr,i)); nullable parent uses IsNull(expr).
// This is an explicit candidate, not an installed Rule or default Spark claim.
Expr source_candidate(Fixture &f, const Expr &input) {
    c::Expression::Children children;
    for (int i = 0; i < 2; ++i) {
        const auto name = i == 0 ? "a" : "b";
        children.push_back(literal(d::Value(name)));
        auto field = make<c::GetStructField>(input, i, std::string(name));
        auto normalized = lemo::bind_native_normalize_nan_and_zero(f.connection,
            make<c::NormalizeNaNAndZero>(field));
        children.push_back(make<c::KnownFloatingPointNormalized>(normalized));
    }
    auto rebuilt = f.compiler.bind_named_struct(make<c::CreateNamedStruct>(std::move(children)));
    Expr result = rebuilt;
    if (input->nullable()) result = make<c::If>(make<c::IsNull>(input),
        literal(d::Value(rebuilt->data_type())), rebuilt);
    return make<c::KnownFloatingPointNormalized>(result);
}
d::Value row_value(double n) {
    return d::Value::STRUCT({{"a", d::Value::DOUBLE(n)}, {"b", d::Value::DOUBLE(n)}});
}
void register_probe(Fixture &f, d::ScalarFunction function) {
    f.connection.context->RunFunctionInTransaction([&] {
        d::CreateScalarFunctionInfo info(std::move(function)); info.SetSchema(d::Identifier("main")); info.internal=true;
        auto &database=d::DatabaseInstance::GetDatabase(*f.connection.context);
        auto &catalog=d::Catalog::GetSystemCatalog(database);
        auto transaction=d::CatalogTransaction::GetSystemTransaction(database); catalog.CreateFunction(transaction,info);
    });
}
void controls(Fixture &f) {
    auto type = row_value(1).type();
    auto input = attr("s", true, type); Plan leaf=make<c::LocalRelation>(Attrs{input});
    Rows rows{{row_value(1)}, {row_value(2)}, {d::Value(type)}};
    const auto original=execute_branch(f,project(input,leaf),leaf,rows);
    const auto candidate=execute_branch(f,project(source_candidate(f,input),leaf),leaf,rows);
    check(original.size()==candidate.size(),"attribute control row count");
    for(size_t i=0;i<original.size();++i)
        check(original[i].ToString()==candidate[i].ToString() && original[i].IsNull()==candidate[i].IsNull(),
            "stable attribute and NULL struct control preserves values");
}
void volatile_witness(Fixture &f, bool null_only) {
    int64_t calls=0; auto type=row_value(1).type();
    const std::string name=null_only?"struct_qualification_null_probe":"struct_qualification_probe";
    d::ScalarFunction probe(d::Identifier(name),d::vector<d::LogicalType>{},type,
        [&](d::DataChunk &input,d::ExpressionState &,d::Vector &output) {
            for(d::idx_t i=0;i<input.size();++i) {
                const auto n=++calls;
                output.SetValue(i,null_only?d::Value(type):row_value(static_cast<double>(n)));
            }
        });
    probe.SetVolatile(); probe.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
    register_probe(f,std::move(probe));
    auto definition=lemo::bind_native_scalar_function(f.connection,"main",name,{});
    auto child=make<c::ApplyFunctionExpression>(definition,c::Expression::Children{});
    check(!child->deterministic(),"real struct probe is volatile");
    auto unused=attr("unused");Plan leaf=make<c::LocalRelation>(Attrs{unused});
    Rows rows(7,std::vector<d::Value>{d::Value::INTEGER(1)});
    calls=0;const auto original=execute_branch(f,project(child,leaf),leaf,rows);const auto original_calls=calls;
    calls=0;const auto candidate=execute_branch(f,project(source_candidate(f,child),leaf),leaf,rows);const auto candidate_calls=calls;
    check(original_calls==7 && original.size()==7 && candidate.size()==7,"original probe once per row");
    bool different=false;
    for(size_t i=0;i<original.size();++i) {
        different |= original[i].ToString()!=candidate[i].ToString();
        if(null_only) check(original[i].IsNull() && candidate[i].IsNull(),"NULL source and candidate remain NULL");
    }
    // Counts and values are observed, not preselected native scheduling claims.
    std::cout<<"struct Task null-only="<<null_only<<" original-calls="<<original_calls
        <<" candidate-calls="<<candidate_calls<<" values-different="<<different<<'\n';
    for(size_t i=0;i<original.size();++i)
        std::cout<<i<<": "<<original[i].ToString()<<" -> "<<candidate[i].ToString()<<'\n';
}
} // namespace
int main() {
    try { e::PlanningHeapHost heap;heap.invoke([](PlanningOwnerAccess &){Fixture fixture; controls(fixture); volatile_witness(fixture,false); volatile_witness(fixture,true);
        std::cout<<"Explicit generic struct qualification observations completed; no rule installed\n";});return 0;
    } catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
