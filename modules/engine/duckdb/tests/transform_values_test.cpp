#include "gtest_runner.hpp"
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/analysis/resolve_lambda_variables.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_string_unary.hpp"
#include "lemo/native_planning/catalyst_concat.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_transaction.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/transaction/meta_transaction.hpp>
#include <cstdint>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>

#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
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
#include "../../../../tests/planning_fixture.hpp"
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected TransformValues rejection: "+std::string(message));}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

};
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
    std::string node_name()const override{return "TransformValuesTaskInput";}std::string arg_string(int32_t)const override{return {};}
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

std::vector<d::Value> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(std::vector<std::pair<Plan,e::SparkPlan::Ptr>>{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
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

auto variable(const char *name){return planning_node<c::UnresolvedNamedLambdaVariable>(std::vector<std::string>{name});}
auto lambda(Expr body,std::vector<const char *> names){c::LambdaFunction::Arguments args;for(const auto *name:names)args.push_back(variable(name));return planning_node<c::LambdaFunction>(std::move(body),std::move(args));}
auto coalesce(Expr a,Expr b){return planning_node<c::Coalesce>(c::Expression::Children{std::move(a),std::move(b)});}
class Resolution final : public c::RuleExecutor<c::LogicalPlan> {
    using Fields=c::PlanningFields<StoredBatches>;
    struct GCArgs { Fields fields; };
    friend struct lemo::catalyst::NodeFactory<Resolution>;
    static GCArgs prepare(Access &access) {
        Batch batch{"LambdaFixture",fixed_point(10,true),{planning_node<c::ResolveLambdaVariables>()}};
        StoredBatches batches;batches.push_back(batch.store(access));
        return {Fields(std::make_tuple(std::move(batches)))};
    }
public:
    Resolution(Access &access,GCArgs &&args) noexcept : RuleExecutor(access),fields_(std::move(args.fields)) {}
    std::string name() const override { return "TransformValuesResolutionFixture"; }
    void Trace(cppgc::Visitor *visitor) const override { RuleExecutor::Trace(visitor);fields_.Trace(visitor); }
protected:
    std::vector<Batch> batches() const override {
        auto access=lemo::execution::CurrentAccess::get();
        std::vector<Batch> result;
        for(const auto &batch:fields_.get<0>()) result.push_back(Batch::load(access,batch));
        return result;
    }
private:
    Fields fields_;
};
Expr resolve(Expr expression,const Attrs &attributes){auto result=planning_cast<const c::Project>(planning_node<Resolution>()->execute(project(std::move(expression),planning_node<c::LocalRelation>(attributes))));return planning_cast<const c::Alias>(result->project_list()[0])->child();}
Expr prepare(Fixture &f,Expr expression,const Attrs &attributes){
    auto result=std::move(expression);
    for(int pass=0;pass<10;++pass){
    result=resolve(result,attributes);
    // Existing native binders only: this fixture prepares the selected scalar
    // source bodies after real name resolution, never evaluates row values.
    result=result->transform_up([&](const Expr &e)->std::optional<Expr>{
        if(!e->children_resolved())return {};
        if(auto arithmetic=planning_cast<const c::BinaryArithmetic>(e);arithmetic&&!arithmetic->binding_matches_input())return lemo::bind_native_binary_arithmetic(f.connection,arithmetic);
        if(auto length=planning_cast<const c::Length>(e);length&&!length->binding_matches_input())return lemo::bind_native_string_unary(f.connection,length);
        if(auto concat=planning_cast<const c::Concat>(e);concat&&!concat->binding_matches_input())return lemo::bind_native_concat(f.connection,c::Expression::Children(concat->children().begin(),concat->children().end()));
        return {};
    });
    if(result->resolved())return result;
    }
    throw std::runtime_error("fixture body did not resolve using actual lambda resolver/native scalar binders");
}
std::vector<d::Value> execute(Fixture &f,const Expr &expression,const Attrs &attributes,const Rows &rows){
    auto native=lemo::CatalystExpressionCompiler(f.connection,c::AttributeSeq(attributes)).compile(expression);d::vector<d::LogicalType> types;for(const auto &attribute:attributes)types.push_back(attribute->data_type());
    d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),types);for(size_t i=0;i<rows.size();++i)for(size_t j=0;j<attributes.size();++j)input.SetValue(j,i,rows[i][j]);input.SetChildCardinality(rows.size());
    std::vector<d::Value> values;f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*native);d::Vector output(expression->data_type());executor.ExecuteExpression(input,output);for(d::idx_t i=0;i<rows.size();++i)values.push_back(output.GetValue(i));});return values;
}
std::vector<d::Value> sql(Fixture &f,const std::string &query){auto result=f.connection.Query(query);result->Complete();if(result->HasError())result->ThrowError();std::vector<d::Value> values;for(d::idx_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i));return values;}
void equal(const std::vector<d::Value> &actual,const std::vector<d::Value> &expected,const char *message){check(actual.size()==expected.size(),message);for(size_t i=0;i<actual.size();++i)check(actual[i].type().EqualsIncludingCollation(expected[i].type())&&d::Value::NotDistinctFrom(actual[i],expected[i]),message);}
d::Value map(d::LogicalType key_type,d::LogicalType value_type,d::vector<d::Value> keys,d::vector<d::Value> values){return d::Value::MAP(key_type,value_type,std::move(keys),std::move(values));}
d::Value int_map(d::vector<d::Value> keys,d::vector<d::Value> values){return map(d::LogicalType::INTEGER,d::LogicalType::INTEGER,std::move(keys),std::move(values));}
d::Value list(d::vector<d::Value> values){return d::Value::LIST(d::LogicalType::INTEGER,std::move(values));}
void check_both(Fixture &f,Expr expression,const Attrs &attributes,const Rows &rows,const std::vector<d::Value> &expected){
    auto prepared=prepare(f,std::move(expression),attributes);equal(execute(f,prepared,attributes,rows),expected,"TransformValues native ExpressionExecutor source/SQL expected values");auto leaf=planning_node<c::LocalRelation>(attributes);equal(execute_branch(f,project(prepared,leaf),leaf,rows),expected,"TransformValues complete Project Task and binary serde source/SQL expected values");check(execute_branch(f,project(prepared,leaf),leaf,{}).empty(),"empty Task preserves result schema");
}
void node_contracts(Fixture &f){
    const auto integer=d::LogicalType::INTEGER;const auto nested=d::LogicalType::LIST(integer);const auto map_type=d::LogicalType::MAP(nested,nested);
    const auto key_facts=c::TypeAnnotations::collection(nested,false),value_facts=c::TypeAnnotations::collection(nested,true);
    auto facts=c::TypeAnnotations::map(map_type,false,key_facts,value_facts);
    auto input=planning_node<c::AttributeReference>("m",map_type,false,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},facts);
    c::Origin origin;origin.line=19;auto pending=c::CurrentOrigin::with_origin(origin,[&]{return planning_node<c::TransformValues>(input,lambda(variable("v"),{"k","v"}));});
    const c::TreeNodeTag<std::string> tag{"transform-values"};pending->set_tag_value(tag,std::string("kept"));
    check(pending->arguments_resolved()&&!pending->resolved()&&!pending->nullable()&&pending->check_argument_data_types().is_success(),"Map HOF source readiness/type/outer NULL contract");
    check(pending->input_types().size()==2&&pending->tree_pattern_bits().contains_pattern(c::TreePattern::HIGH_ORDER_FUNCTION),"inherited argument/function types and pattern");
    bool called=false;auto bound=planning_cast<const c::TransformValues>(pending->bind([&](const Expr &,const c::HigherOrderFunction::ArgumentTypes &types){
        called=true;check(types.size()==2&&types[0].first==c::AnnotatedType(nested,key_facts)&&!types[0].second&&types[1].first==c::AnnotatedType(nested,value_facts)&&!types[1].second&&c::CurrentOrigin::get().line==19,"exact two key/value annotated types and NULL facts passed to binder");
        auto k=planning_node<c::NamedLambdaVariable>("k",nested,false,c::ExprId::new_expr_id(),planning_node<c::LambdaVariableIdentity>(),key_facts);auto v=planning_node<c::NamedLambdaVariable>("v",nested,false,c::ExprId::new_expr_id(),planning_node<c::LambdaVariableIdentity>(),value_facts);return planning_node<c::LambdaFunction>(v,c::LambdaFunction::Arguments{k,v});
    }));
    check(called&&bound->resolved()&&bound->node_name()=="transform_values"&&bound->origin().line==19&&bound->get_tag_value(tag)==std::optional<std::string>{"kept"},"bind retains concrete node/Origin/tags");
    check(bound->data_type()==map_type&&c::same_type_annotations(bound->type_annotations()->children()[0],key_facts)&&c::same_type_annotations(bound->type_annotations()->children()[1],value_facts)&&!*bound->type_annotations()->contains_null(),"result MAP retains key annotation and lambda value annotation/NULL");
    check(bound->key_variable()->data_type()==nested&&!bound->key_variable()->nullable()&&bound->value_variable()->data_type()==nested&&!bound->value_variable()->nullable(),"key/value getters are source variables, not list index parameters");
    check(bound->clone()->fast_equals(*bound)&&bound->clone()->hash_code()==bound->hash_code(),"clone preserves variable identity and structure");
    auto unannotated=attr("unknown",true,d::LogicalType::MAP(integer,integer));auto unknown=planning_cast<const c::TransformValues>(resolve(planning_node<c::TransformValues>(unannotated,lambda(variable("v"),{"k","v"})),{unannotated}));check(!unknown->key_variable()->nullable()&&unknown->value_variable()->nullable()&&unknown->nullable()&&*unknown->type_annotations()->contains_null(),"unknown map values conservatively nullable; keys nonnullable");
    auto key_only=planning_cast<const c::TransformValues>(resolve(planning_node<c::TransformValues>(unannotated,lambda(variable("k"),{"k","v"})),{unannotated}));check(!*key_only->type_annotations()->contains_null(),"key-only lambda can replace NULL input value with nonNULL output");
    auto replacement=attr("other",false,map_type);auto copied=planning_cast<const c::TransformValues>(bound->with_new_children({replacement,bound->function()}));check(copied->argument()==replacement&&copied->function()==bound->function(),"binary child copy retains source lambda");
    rejects([&]{pending->bind({});},"missing higher-order lambda binder");rejects([&]{pending->bind([](const Expr &,const c::HigherOrderFunction::ArgumentTypes &)->e::PlanningBorrow<const c::LambdaFunction>{return {};});},"lambda binder returned null");
    auto invalid=planning_node<c::TransformValues>(literal(d::Value::INTEGER(1)),bound->function());check(invalid->check_argument_data_types().is_failure(),"only MAP input accepted");
    auto separated=planning_node<c::NamedLambdaVariable>("separate",nested,false,bound->value_variable()->expr_id(),c::NamedLambdaVariable::Identity{},value_facts);auto with_copy=planning_node<c::TransformValues>(input,planning_node<c::LambdaFunction>(separated,c::LambdaFunction::Arguments{bound->key_variable(),bound->value_variable()}));check(with_copy->function_for_eval()==bound->value_variable(),"functionsForEval reunifies separately instantiated variables by ExprId");
    auto renamed=planning_cast<const c::TransformValues>(resolve(planning_node<c::TransformValues>(input,lambda(variable("x"),{"unused","x"})),{input}));check(bound->semantic_equals(*renamed),"HOF canonicalization ignores lambda spelling/runtime identity");
    (void)f;
}
void source_examples(Fixture &f){
    const auto integer=d::LogicalType::INTEGER;const auto type=d::LogicalType::MAP(integer,integer);auto m=attr("m",true,type);auto nil=d::Value(integer);
    // Native MAP order is deliberately 3,1,2, so equality alone cannot hide
    // key reordering by the adapter.
    Rows rows{{int_map({3,1,2},{3,1,2})},{int_map({3,1,2},{3,1,nil})},{int_map({},{})},{d::Value(type)}};
    auto plus_one=planning_node<c::TransformValues>(m,lambda(planning_node<c::Add>(variable("v"),literal(d::Value::INTEGER(1))),{"k","v"}));
    check_both(f,plus_one,{m},rows,{int_map({3,1,2},{4,2,3}),int_map({3,1,2},{4,2,nil}),int_map({},{}),d::Value(type)});
    auto square_key=planning_node<c::TransformValues>(m,lambda(planning_node<c::Multiply>(variable("k"),variable("k")),{"k","v"}));
    check_both(f,square_key,{m},rows,{int_map({3,1,2},{9,1,4}),int_map({3,1,2},{9,1,4}),int_map({},{}),d::Value(type)});
    auto nested=planning_node<c::TransformValues>(plus_one,lambda(variable("k"),{"k","v"}));
    check_both(f,nested,{m},rows,{int_map({3,1,2},{3,1,2}),int_map({3,1,2},{3,1,2}),int_map({},{}),d::Value(type)});
    const auto strings=d::LogicalType::MAP(d::LogicalType::VARCHAR,d::LogicalType::VARCHAR);auto s=attr("s",true,strings);
    auto inputs=sql(f,"SELECT m FROM (VALUES (map(['a','bb','ccc'],['xy','yz','zx'])),(map(['a','bb','ccc'],['xy',NULL,'zx'])),(map([]::VARCHAR[],[]::VARCHAR[])),(NULL::MAP(VARCHAR,VARCHAR))) t(m)");Rows string_rows;for(const auto &input:inputs)string_rows.push_back({input});
    auto concat=planning_node<c::TransformValues>(s,lambda(planning_node<c::Concat>(c::Expression::Children{variable("k"),variable("v")}),{"k","v"}));
    check_both(f,concat,{s},string_rows,sql(f,"SELECT m FROM (VALUES (map(['a','bb','ccc'],['axy','bbyz','ccczx'])),(map(['a','bb','ccc'],['axy',NULL,'ccczx'])),(map([]::VARCHAR[],[]::VARCHAR[])),(NULL::MAP(VARCHAR,VARCHAR))) t(m)"));
    auto nested_concat=planning_node<c::TransformValues>(concat,lambda(planning_node<c::Concat>(c::Expression::Children{variable("k"),variable("v")}),{"k","v"}));
    check_both(f,nested_concat,{s},string_rows,sql(f,"SELECT m FROM (VALUES (map(['a','bb','ccc'],['aaxy','bbbbyz','cccccczx'])),(map(['a','bb','ccc'],['aaxy',NULL,'cccccczx'])),(map([]::VARCHAR[],[]::VARCHAR[])),(NULL::MAP(VARCHAR,VARCHAR))) t(m)"));
    // Native Length's exact result type is independently supplied by SQL;
    // Spark's INT storage type is not assumed to override DuckDB computation.
    auto length_plus=planning_node<c::TransformValues>(s,lambda(planning_node<c::Add>(planning_node<c::Length>(variable("v")),literal(d::Value::BIGINT(1))),{"k","v"}));
    check_both(f,length_plus,{s},string_rows,sql(f,"SELECT CASE WHEN m IS NULL THEN NULL ELSE map_from_entries(list_transform(map_entries(m),lambda e:row(e.key,length(e.value)+1::BIGINT))) END FROM (VALUES (map(['a','bb','ccc'],['xy','yz','zx'])),(map(['a','bb','ccc'],['xy',NULL,'zx'])),(map([]::VARCHAR[],[]::VARCHAR[])),(NULL::MAP(VARCHAR,VARCHAR))) t(m)"));
    auto key_projection=planning_node<c::TransformValues>(s,lambda(variable("k"),{"k","v"}));check_both(f,key_projection,{s},string_rows,sql(f,"SELECT m FROM (VALUES (map(['a','bb','ccc'],['a','bb','ccc'])),(map(['a','bb','ccc'],['a','bb','ccc'])),(map([]::VARCHAR[],[]::VARCHAR[])),(NULL::MAP(VARCHAR,VARCHAR))) t(m)"));
    // A source example changes VARCHAR input values into INTEGER key-derived
    // results, proving the result MAP value type is owned by the lambda.
    auto mixed=attr("mixed",true,d::LogicalType::MAP(integer,d::LogicalType::VARCHAR));
    check_both(f,planning_node<c::TransformValues>(mixed,lambda(planning_node<c::Multiply>(variable("k"),variable("k")),{"k","v"})),{mixed},{{map(integer,d::LogicalType::VARCHAR,{1,2,3},{"x","y","z"})}},{int_map({1,2,3},{1,4,9})});
}
void resolution_and_rejections(Fixture &f){
    const auto type=d::LogicalType::MAP(d::LogicalType::INTEGER,d::LogicalType::INTEGER);auto m=attr("m",true,type),v=attr("v");
    auto transform=planning_cast<const c::TransformValues>(resolve(planning_node<c::TransformValues>(m,lambda(variable("V"),{"K","V"})),{m,v}));
    check(planning_cast<const c::LambdaFunction>(transform->function())->function()==transform->value_variable()&&transform->references().size()==1,"actual resolver binds local names independently of same-named input column");
    auto hidden=planning_cast<const c::TransformValues>(resolve(planning_node<c::TransformValues>(m,v),{m,v}));auto hidden_lambda=planning_cast<const c::LambdaFunction>(hidden->function());check(hidden_lambda->hidden()&&hidden_lambda->arguments().size()==2&&hidden_lambda->function()==v,"independent body becomes real hidden two-argument lambda");
    for(const auto &names:std::vector<std::vector<const char *>>{{"k"},{"k","v","x"}})rejects([&]{resolve(planning_node<c::TransformValues>(m,lambda(literal(d::Value::INTEGER(1)),names)),{m});},"Lambda argument count mismatch");
    // Like the source resolver, an already resolved zero-argument lambda
    // bypasses name resolution; its malformed physical shape is rejected at
    // the concrete node/compiler boundary instead of pretending it was parsed.
    auto zero=resolve(planning_node<c::TransformValues>(m,lambda(literal(d::Value::INTEGER(1)),{})),{m});
    rejects([&]{lemo::CatalystExpressionCompiler(f.connection,c::AttributeSeq({m})).compile(zero);},"requires exactly two lambda variables");
    rejects([&]{resolve(planning_node<c::TransformValues>(m,lambda(variable("x"),{"x","X"})),{m});},"Duplicate lambda argument names");
    auto key=planning_node<c::NamedLambdaVariable>("k",d::LogicalType::INTEGER,false),value=planning_node<c::NamedLambdaVariable>("v",d::LogicalType::INTEGER,true);
    lemo::CatalystExpressionCompiler compiler(f.connection,c::AttributeSeq({m}));
    auto dangling=planning_node<c::NamedLambdaVariable>("dangling",d::LogicalType::INTEGER,true);rejects([&]{compiler.compile(dangling);},"lexical scope");
    auto foreign_id=value->expr_id();foreign_id.process_id[0]^=1;auto foreign=planning_node<c::NamedLambdaVariable>("v",d::LogicalType::INTEGER,true,foreign_id);
    auto foreign_node=planning_node<c::TransformValues>(m,planning_node<c::LambdaFunction>(foreign,c::LambdaFunction::Arguments{key,value}));rejects([&]{compiler.compile(foreign_node);},"lambda variable outside lexical scope");
    auto wrong_type=planning_node<c::NamedLambdaVariable>("v",d::LogicalType::BIGINT,true);rejects([&]{compiler.compile(planning_node<c::TransformValues>(m,planning_node<c::LambdaFunction>(wrong_type,c::LambdaFunction::Arguments{key,wrong_type})));},"parameter type differs from native MAP layout");
    auto duplicate_identity=planning_node<c::NamedLambdaVariable>("v",d::LogicalType::INTEGER,true,key->expr_id());rejects([&]{compiler.compile(planning_node<c::TransformValues>(m,planning_node<c::LambdaFunction>(duplicate_identity,c::LambdaFunction::Arguments{key,duplicate_identity})));},"duplicate lambda parameter identity");
    auto not_map=planning_node<c::TransformValues>(literal(d::Value::INTEGER(1)),planning_node<c::LambdaFunction>(value,c::LambdaFunction::Arguments{key,value}));rejects([&]{compiler.compile(not_map);},"TransformValues requires native MAP");
    auto missing=planning_node<c::TransformValues>(m,planning_node<c::LambdaFunction>(value,c::LambdaFunction::Arguments{key}));rejects([&]{missing->key_variable();},"requires exactly two lambda variables");rejects([&]{missing->value_variable();},"requires exactly two lambda variables");
    // A rejected compile must leave the same compiler reusable.
    auto valid=prepare(f,planning_node<c::TransformValues>(m,lambda(variable("v"),{"k","v"})),{m});
    auto recovered=compiler.compile(valid);
    const auto expected=int_map({3,1},{7,d::Value(d::LogicalType::INTEGER)});
    d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{type});input.SetValue(0,0,expected);input.SetChildCardinality(1);
    f.connection.context->RunFunctionInTransaction([&]{
        d::ExpressionExecutor executor(*f.connection.context,*recovered);d::Vector output(type);executor.ExecuteExpression(input,output);
        equal({output.GetValue(0)},{expected},"same compiler after rejected lexical shapes executes fixed complete MAP including key order and NULL");
    });
}
void nested_scopes(Fixture &f){
    const auto integer=d::LogicalType::INTEGER;const auto ints=d::LogicalType::LIST(integer);const auto imap=d::LogicalType::MAP(integer,integer);
    const auto map_of_lists=d::LogicalType::MAP(integer,ints);auto ml=attr("ml",true,map_of_lists),fallback=attr("v");
    auto input=map(integer,ints,{3,1,2},{list({1,d::Value(integer)}),d::Value(ints),list({})});
    auto inner=planning_node<c::ArrayTransform>(variable("v"),lambda(coalesce(variable("x"),variable("k")),{"x"}));
    check_both(f,planning_node<c::TransformValues>(ml,lambda(inner,{"k","v"})),{ml},{{input}},{map(integer,ints,{3,1,2},{list({1,3}),d::Value(ints),list({})})});
    auto root_capture=planning_node<c::ArrayTransform>(variable("v"),lambda(coalesce(variable("x"),coalesce(fallback,fallback)),{"x"}));
    check_both(f,planning_node<c::TransformValues>(ml,lambda(root_capture,{"k","v"})),{ml,fallback},{{input,40}},{map(integer,ints,{3,1,2},{list({1,40}),d::Value(ints),list({})})});
    const auto maps=d::LogicalType::LIST(imap);auto array=attr("maps",true,maps);
    auto transform=planning_node<c::TransformValues>(variable("m"),lambda(coalesce(variable("v"),variable("i")),{"k","v"}));
    auto outer=planning_node<c::ArrayTransform>(array,lambda(transform,{"m","i"}));
    const auto array_input=d::Value::LIST(imap,{int_map({3},{d::Value(integer)}),d::Value(imap),int_map({2,1},{d::Value(integer),5}),int_map({},{})});
    const auto array_expected=d::Value::LIST(imap,{int_map({3},{0}),d::Value(imap),int_map({2,1},{2,5}),int_map({},{})});
    check_both(f,outer,{array},{{array_input}},{array_expected});
    // Index adaptation is configured by the existing ArrayTransform frame,
    // never by the second (value) parameter of a nested map lambda.
    check(!f.connection.Query("SET dialect_compatibility_mode='spark'")->HasError(),"set SPARK dialect fixture");
    check_both(f,outer,{array},{{array_input}},{array_expected});
    check(!f.connection.Query("RESET dialect_compatibility_mode")->HasError(),"reset native dialect fixture");
    const auto nested_map_type=d::LogicalType::MAP(integer,imap);auto nested=attr("nested",true,nested_map_type);
    auto shadow=planning_node<c::TransformValues>(variable("v"),lambda(variable("k"),{"k","v"}));
    check_both(f,planning_node<c::TransformValues>(nested,lambda(shadow,{"k","v"})),{nested},{{map(integer,imap,{30,10},{int_map({3,1},{7,8}),int_map({2},{d::Value(integer)})})}},{map(integer,imap,{30,10},{int_map({3,1},{3,1}),int_map({2},{2})})});
    // Source key and value variables of different widths must be projections
    // from the same entry, not accidentally reversed physical slots.
    auto different=attr("different",true,d::LogicalType::MAP(d::LogicalType::BIGINT,d::LogicalType::VARCHAR));
    check_both(f,planning_node<c::TransformValues>(different,lambda(variable("k"),{"k","v"})),{different},{{map(d::LogicalType::BIGINT,d::LogicalType::VARCHAR,{d::Value::BIGINT(9000000000LL),d::Value::BIGINT(2)},{"a",d::Value(d::LogicalType::VARCHAR)})}},{map(d::LogicalType::BIGINT,d::LogicalType::BIGINT,{d::Value::BIGINT(9000000000LL),d::Value::BIGINT(2)},{d::Value::BIGINT(9000000000LL),d::Value::BIGINT(2)})});
}
void selected_batches(Fixture &f){
    const auto type=d::LogicalType::MAP(d::LogicalType::INTEGER,d::LogicalType::INTEGER);auto m=attr("m",true,type);
    auto expression=prepare(f,planning_node<c::TransformValues>(m,lambda(variable("k"),{"k","v"})),{m});auto native=lemo::CatalystExpressionCompiler(f.connection,c::AttributeSeq({m})).compile(expression);
    d::vector<d::Value> keys,values;for(int i=4999;i>=0;--i){keys.push_back(d::Value::INTEGER(i));values.push_back(d::Value(d::LogicalType::INTEGER));}
    auto large=int_map(keys,values),expected=int_map(keys,keys);d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{type});input.SetValue(0,0,int_map({},{}));input.SetValue(0,1,large);input.SetValue(0,2,d::Value(type));input.SetChildCardinality(3);
    d::SelectionVector selection(4);selection.set_index(0,0);selection.set_index(1,1);selection.set_index(2,1);selection.set_index(3,2);input.data[0].Slice(selection,4);input.SetChildCardinality(4);
    std::vector<d::Value> actual;f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*native);d::Vector out(type);executor.ExecuteExpression(input,out);for(d::idx_t i=0;i<4;++i)actual.push_back(out.GetValue(i));});
    equal(actual,{int_map({},{}),expected,expected,d::Value(type)},"selected duplicate map rows cross engine batches without key reorder/value leakage");
    auto leaf=planning_node<c::LocalRelation>(Attrs{m});equal(execute_branch(f,project(expression,leaf),leaf,{{large}}),{expected},"large map native Task/serde crosses vector batches");
    const auto &entries=d::MapValue::GetChildren(actual[1]);check(entries.size()==5000&&d::StructValue::GetChildren(entries.front())[0].GetValue<int32_t>()==4999&&d::StructValue::GetChildren(entries.back())[0].GetValue<int32_t>()==0,"key order retained independently of matching values");
}
void restore_lifetime(Fixture &f){
    const auto type=d::LogicalType::MAP(d::LogicalType::INTEGER,d::LogicalType::INTEGER);auto m=attr("m",true,type),fallback=attr("fallback");const Attrs attributes{m,fallback};
    const auto raw=planning_node<c::TransformValues>(m,lambda(coalesce(variable("v"),fallback),{"k","v"}));
    lemo::NativeExpressionSnapshot snapshot;
    {Fixture producer;auto expression=prepare(producer,raw,attributes);auto native=lemo::CatalystExpressionCompiler(producer.connection,c::AttributeSeq(attributes)).compile(expression);snapshot=lemo::snapshot_native_expression(producer.connection,*native);}
    auto restored=lemo::restore_native_expression(f.connection,snapshot);d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{type,d::LogicalType::INTEGER});input.SetValue(0,0,int_map({3,1},{d::Value(d::LogicalType::INTEGER),4}));input.SetValue(1,0,d::Value::INTEGER(17));input.SetChildCardinality(1);
    f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*restored);d::Vector result(type);executor.ExecuteExpression(input,result);equal({result.GetValue(0)},{int_map({3,1},{17,4})},"native map lambda/capture survives producer-node and engine destruction");});
    Fixture changed;check(!changed.connection.Query("SET dialect_compatibility_mode='spark'")->HasError(),"restoration environment fixture");rejects([&]{lemo::restore_native_expression(changed.connection,snapshot);},"native semantic expression dialect mismatch");
    auto fresh=prepare(changed,raw,attributes);check(bool(lemo::CatalystExpressionCompiler(changed.connection,c::AttributeSeq(attributes)).compile(fresh)),"same Catalyst map description can freshly compile in changed dialect");
}
void register_probe(Fixture &f,d::ScalarFunction function){
    f.connection.context->RunFunctionInTransaction([&]{d::CreateScalarFunctionInfo info(std::move(function));info.SetSchema(d::Identifier("main"));info.internal=true;auto &database=d::DatabaseInstance::GetDatabase(*f.connection.context);auto &catalog=d::Catalog::GetSystemCatalog(database);auto transaction=d::CatalogTransaction::GetSystemTransaction(database);catalog.CreateFunction(transaction,info);});
}
void once_and_errors(Fixture &f){
    const auto integer=d::LogicalType::INTEGER;const auto type=d::LogicalType::MAP(integer,integer);int64_t argument_calls=0,body_calls=0;bool fail_argument=false,fail_body=false;
    // Native test-worker probes follow the existing qualification fixture:
    // observable counters only, with no production evaluator/provider bypass.
    d::ScalarFunction argument_probe("transform_values_argument_probe",d::vector<d::LogicalType>{},type,[&](d::DataChunk &input,d::ExpressionState &,d::Vector &output){for(d::idx_t i=0;i<input.size();++i){const auto ordinal=argument_calls++;if(fail_argument)throw std::runtime_error("transform_map_argument_error");switch(ordinal%4){case 0:output.SetValue(i,int_map({3,1},{d::Value(integer),4}));break;case 1:output.SetValue(i,d::Value(type));break;case 2:output.SetValue(i,int_map({},{}));break;default:output.SetValue(i,int_map({2},{7}));break;}}});
    argument_probe.SetVolatile();argument_probe.SetFallible();argument_probe.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);register_probe(f,std::move(argument_probe));
    d::ScalarFunction body_probe("transform_values_body_probe",d::vector<d::LogicalType>{integer,integer},integer,[&](d::DataChunk &input,d::ExpressionState &,d::Vector &output){for(d::idx_t i=0;i<input.size();++i){++body_calls;if(fail_body)throw std::runtime_error("transform_map_body_error");output.SetValue(i,input.GetValue(0,i));}});
    body_probe.SetVolatile();body_probe.SetFallible();body_probe.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);register_probe(f,std::move(body_probe));
    auto argument_definition=lemo::bind_native_scalar_function(f.connection,"main","transform_values_argument_probe",{});
    auto body_definition=lemo::bind_native_scalar_function(f.connection,"main","transform_values_body_probe",{c::AnnotatedType(integer),c::AnnotatedType(integer)});
    auto argument=planning_node<c::ApplyFunctionExpression>(argument_definition,c::Expression::Children{});
    auto body=planning_node<c::ApplyFunctionExpression>(body_definition,c::Expression::Children{variable("k"),variable("v")});
    auto unused=attr("unused");const Attrs attributes{unused};const Rows rows{{1},{1},{1},{1}};auto leaf=planning_node<c::LocalRelation>(attributes);
    auto expression=prepare(f,planning_node<c::TransformValues>(argument,lambda(body,{"k","v"})),attributes);
    check(!expression->deterministic()&&expression->throwable(),"native volatile/fallible child metadata survives map HOF");
    const std::vector<d::Value> expected{int_map({3,1},{3,1}),d::Value(type),int_map({},{}),int_map({2},{2})};
    for(bool task:{false,true}){
        argument_calls=body_calls=0;auto actual=task?execute_branch(f,project(expression,leaf),leaf,rows):execute(f,expression,attributes,rows);equal(actual,expected,"native probes preserve key order and NULL/empty result");check(argument_calls==4&&body_calls==3,"map argument once per row; body once per entry including NULL values, skipped for NULL/empty maps");
        argument_calls=body_calls=0;fail_argument=true;rejects([&]{if(task)execute_branch(f,project(expression,leaf),leaf,rows);else execute(f,expression,attributes,rows);},"transform_map_argument_error");check(argument_calls==1&&body_calls==0,"map child failure propagates without body execution or retry");fail_argument=false;
        argument_calls=body_calls=0;fail_body=true;rejects([&]{if(task)execute_branch(f,project(expression,leaf),leaf,rows);else execute(f,expression,attributes,rows);},"transform_map_body_error");check(body_calls==1,"first native body failure propagates without duplicate invocation");fail_body=false;
    }
}
} // namespace

TEST(CatalystTransformValues, NodeContracts) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        node_contracts(f);
    });
    host.close();
}

TEST(CatalystTransformValues, SourceExamples) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        source_examples(f);
    });
    host.close();
}

TEST(CatalystTransformValues, ResolutionAndRejections) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        resolution_and_rejections(f);
    });
    host.close();
}

TEST(CatalystTransformValues, NestedScopes) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        nested_scopes(f);
    });
    host.close();
}

TEST(CatalystTransformValues, SelectedBatches) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        selected_batches(f);
    });
    host.close();
}

TEST(CatalystTransformValues, RestoreLifetime) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        restore_lifetime(f);
    });
    host.close();
}

TEST(CatalystTransformValues, OnceAndErrors) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        once_and_errors(f);
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
