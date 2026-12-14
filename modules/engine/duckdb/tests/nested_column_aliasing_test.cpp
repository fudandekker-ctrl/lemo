#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/nested_column_aliasing.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/lambda_function.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <algorithm>
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Plan=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
using Rows=std::vector<std::vector<d::Value>>;
void check(bool v,const char *message){if(!v)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *message){try{f();}catch(const std::exception &ex){if(std::string(ex.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected nested alias rejection");}
auto schema_relation(c::PlanSchema schema){auto access=c::CurrentAccess::get();return c::LocalRelation::from_schema(access,schema);}
auto field(Expr child,int index,std::optional<std::string> name={}){return planning_node<c::GetStructField>(std::move(child),index,std::move(name));}
auto named(Expr expression,const char *name="out"){return planning_node<c::Alias>(std::move(expression),name);}
auto project(c::Project::ProjectList list,Plan child){return planning_node<c::Project>(std::move(list),std::move(child));}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    d::LogicalType inner=d::LogicalType::STRUCT({{"a",d::LogicalType::INTEGER},{"b",d::LogicalType::INTEGER}});
    d::LogicalType type=d::LogicalType::STRUCT({{"MixedCase",d::LogicalType::INTEGER},{"unused",d::LogicalType::INTEGER},{"nested",inner}});
    e::PlanningBorrow<const c::AttributeReference> s=planning_node<c::AttributeReference>("s",type),v=planning_node<c::AttributeReference>("v",d::LogicalType::INTEGER);
    e::PlanningBorrow<const c::LocalRelation> leaf=planning_node<c::LocalRelation>(Attrs{s,v});
    auto sort(Plan child){return planning_node<c::Sort>(c::SortOrder::Ordering{planning_node<c::SortOrder>(v,c::SortDirection::ascending())},false,std::move(child));}
    d::Value scalar(const std::string &sql){auto result=connection.Query("SELECT "+sql);if(result->HasError())result->ThrowError();auto batch=result->Fetch();check(batch&&batch->size()==1,"native scalar fixture");return batch->GetValue(0,0);}
};
void root_and_path_identity(Fixture &f) {
    using N=c::NestedColumnAliasing;
    auto first=field(f.s,0),cosmetic=field(f.s,0,"MixedCase"),parent=field(f.s,2),nested=field(parent,0);
    auto partial=N::get_attribute_to_extract_values({first,cosmetic,first},{});
    check(partial.size()==1&&partial.begin()->second.size()==2,"structural distinct retains cosmetic variants while canonical count counts once");
    check(N::get_attribute_to_extract_values({first,f.s},{}).empty()&&N::get_attribute_to_extract_values({first},{f.s}).empty(),"whole root and exclusive attributes prohibit pruning");
    check(N::get_attribute_to_extract_values({first,field(f.s,1),parent},{}).empty(),"equal total leaf count does not alias all fields");
    auto parents=N::get_attribute_to_extract_values({parent,nested},{});
    check(parents.size()==1&&parents.begin()->second.size()==1&&parents.begin()->second[0]->fast_equals(*parent),"semantic parent path removes redundant child access");
    auto middle=planning_node<c::Coalesce>(c::Expression::Children{parent,parent});auto top=field(middle,0);
    auto inside=N::get_attribute_to_extract_values({top},{});
    check(inside.size()==1&&inside.begin()->second[0]->fast_equals(*parent),"unsupported intervening expression retains innermost legal extraction");
    auto other=planning_node<c::AttributeReference>("other",f.type);auto multi=field(planning_node<c::Coalesce>(c::Expression::Children{f.s,other}),0);
    check(N::get_attribute_to_extract_values({multi},{}).empty(),"cross-root expression cannot become a single root extractor");
    auto lambda=planning_node<c::NamedLambdaVariable>("lambda",f.type,true);
    check(N::get_attribute_to_extract_values({field(lambda,0)},{}).empty(),"lambda variable cannot be aliased as an attribute root");
    auto arrays=planning_node<c::AttributeReference>("arrays",d::LogicalType::LIST(f.type));
    auto aggregate=lemo::bind_native_first(f.connection,arrays,false)->to_aggregate_expression();
    auto aggregate_field=field(planning_node<c::GetArrayItem>(aggregate,planning_node<c::Literal>(d::Value::INTEGER(0))),0);
    check(N::get_attribute_to_extract_values({aggregate_field},{}).empty(),"actual AggregateFunction inside extraction cannot move into Project");
    auto map_type=d::LogicalType::MAP(d::LogicalType::VARCHAR,f.type);auto map=planning_node<c::AttributeReference>("m",map_type);
    auto array_field=planning_node<c::GetArrayStructFields>(planning_node<c::MapValues>(map),c::StructField{"MixedCase",d::LogicalType::INTEGER,true,{}},0,3,true);
    check(N::get_attribute_to_extract_values({array_field},{}).size()==1,"MapValues is accepted array-field extractor root");
}
void ordinary_rewrites(Fixture &f) {
    auto rule=planning_node<c::NestedColumnAliasing>();auto source=project({named(field(f.s,0,"MixedCase"))},f.sort(f.leaf));
    auto result=rule->unapply(source);check(result.has_value(),"Project Sort partial fields eligible");
    auto upper=planning_cast<const c::Project>(*result);auto sort=planning_cast<const c::Sort>(upper->child());auto lower=planning_cast<const c::Project>(sort->child());
    auto alias=planning_cast<const c::Alias>(lower->project_list()[0]);
    check(alias&&alias->name()=="_extract_MixedCase"&&alias->child()->fast_equals(*field(f.s,0,"MixedCase"))&&lower->project_list()[1]==f.v,"new projections preserve field case and untouched child output order");
    check(upper->project_list()[0]->references()==c::AttributeSet(alias->to_attribute()),"upper references new field alias by ExprId");
    c::NestedColumnAliasingOptions off;off.nested_schema_pruning_enabled=false;
    check(!planning_node<c::NestedColumnAliasing>(off)->unapply(source),"ordinary helper is controlled by schema flag independently");
    auto condition=planning_node<c::IsNotNull>(field(f.s,0));
    auto special=project({named(field(f.s,0))},planning_node<c::Filter>(condition,f.sort(f.leaf)));
    auto filtered=planning_cast<const c::Project>(*rule->unapply(special));auto filter=planning_cast<const c::Filter>(filtered->child());
    check(filter&&dynamic_cast<const c::Project *>((&*filter->child()))&&filter->condition()->references().size()==1,"special Project Filter supported-node shape replaces condition and child projection");
    check(!rule->unapply(project({named(field(f.s,0))},planning_node<c::Filter>(condition,f.leaf))),"Filter is not added to generic project-push whitelist");
    auto aggregate=planning_node<c::Aggregate>(c::Expression::Children{field(f.s,0)},c::Aggregate::AggregateList{named(field(f.s,0))},f.leaf);
    auto aggregated=planning_cast<const c::Aggregate>(*rule->unapply(aggregate));
    check(dynamic_cast<const c::Project *>((&*aggregated->child()))&&aggregated->grouping_expressions()[0]->references().subset_of(aggregated->child()->output_set()),"bare Aggregate rewrites fields and inserts child projection");
    auto output=planning_node<c::AttributeReference>("expanded",d::LogicalType::INTEGER);
    auto expand=planning_node<c::Expand>(c::Expand::Projections{{field(f.s,0)}},Attrs{output},f.leaf);
    check(rule->unapply(expand).has_value(),"bare Expand is direct pruning target");
}
struct GeneratorCase {e::PlanningBorrow<const c::AttributeReference> input;e::PlanningBorrow<const c::LocalRelation> leaf;e::PlanningBorrow<const c::Generate> generate;};
GeneratorCase generator_case(Fixture &f,bool annotations=true,bool positional=false) {
    const auto array=d::LogicalType::LIST(f.type);
    auto input=planning_node<c::AttributeReference>("items",array,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},annotations?c::TypeAnnotations::native_empty(array):c::TypeAnnotationsPtr{});
    auto leaf=planning_node<c::LocalRelation>(Attrs{input});e::PlanningBorrow<const c::Generator> generator=positional?e::PlanningBorrow<const c::Generator>(planning_node<c::PosExplode>(input)):e::PlanningBorrow<const c::Generator>(planning_node<c::Explode>(input));
    auto output=schema_relation(c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
    for(auto &attribute:output)attribute=planning_node<c::AttributeReference>(std::string("user_")+attribute->name(),attribute->data_type(),false,c::MetadataBuilder().put("old",true).build(),attribute->expr_id(),std::vector<std::string>{"old"},attribute->type_annotations());
    auto generate=planning_node<c::Generate>(generator,std::vector<int32_t>{0},true,std::optional<std::string>{"q"},output,leaf);
    return {input,leaf,generate};
}
void generator_rewrites(Fixture &f) {
    for(bool supplied:{true,false})for(bool positional:{true,false}) {
        auto fixture=generator_case(f,supplied,positional);auto generated=fixture.generate->qualified_generator_output().back();
        auto original=project({named(field(generated,0,"MixedCase"))},fixture.generate);
        check(original->resolved(),"input generator fixture must be a resolved plan");
        auto rewritten=planning_node<c::GeneratorNestedColumnAliasing>()->unapply(original);check(rewritten.has_value(),"single generator struct field rewrites");
        auto p=planning_cast<const c::Project>(*rewritten);auto g=planning_cast<const c::Generate>(p->child());const auto out=g->generator_output().back();
        check(out->data_type()==d::LogicalType::INTEGER&&out->expr_id()==generated->expr_id()&&out->name()==generated->name(),"generator output type changes but old ExprId/name survive");
        check(out->nullable()&&out->qualifier().empty()&&!out->metadata().contains("old")&&g->qualified_generator_output().back()->qualifier()==std::vector<std::string>{"q"},"new schema owns nullable/metadata and raw qualifier resets before Generate reapplies qualifier/outer");
        check(dynamic_cast<const c::GetArrayStructFields *>((&*g->generator()->children()[0]))&&p->project_list()[0]->references().contains(*g->output().back()),"field path becomes array extraction and top field becomes generated scalar attribute");
        check(p->resolved(),"rewritten plan remains resolved, including unknown original input annotations");
        for(bool schema:{true,false})for(bool expressions:{true,false}) {
            c::NestedColumnAliasingOptions options;options.nested_schema_pruning_enabled=schema;options.nested_pruning_on_expressions=expressions;
            check(planning_node<c::GeneratorNestedColumnAliasing>(options)->unapply(original).has_value()==(schema||expressions),"Project Generate uses OR of two independent switches");
        }
    }
    auto fixture=generator_case(f);auto generated=fixture.generate->qualified_generator_output().back();
    auto multiple=project({named(field(generated,0)),named(field(generated,1),"second")},fixture.generate);
    auto kept=planning_cast<const c::Project>(*planning_node<c::GeneratorNestedColumnAliasing>()->unapply(multiple));auto g=planning_cast<const c::Generate>(kept->child());
    check(g->generator_output().back()->data_type()==f.type,"multiple generator output fields remain unpushed");
    auto inline_input=planning_node<c::AttributeReference>("inlines",d::LogicalType::LIST(d::LogicalType::STRUCT({{"part",f.type},{"other",d::LogicalType::INTEGER}})));
    auto inline_gen=planning_node<c::Inline>(inline_input);auto inline_out=schema_relation(c::PlanSchema{inline_gen->element_schema_annotations()->fields()})->output();
    auto inline_leaf=planning_node<c::LocalRelation>(Attrs{inline_input});auto inline_plan=planning_node<c::Generate>(inline_gen,std::vector<int32_t>{0},false,std::nullopt,inline_out,inline_leaf);
    auto inline_project=project({named(field(inline_out[0],0))},inline_plan);
    auto inline_result=planning_cast<const c::Project>(*planning_node<c::GeneratorNestedColumnAliasing>()->unapply(inline_project));
    check(planning_cast<const c::Generate>(inline_result->child())->generator()->fast_equals(*inline_gen),"Inline is eligible for input pruning but not Explode output path rewriting");
    auto container=d::LogicalType::STRUCT({{"items",d::LogicalType::LIST(f.type)},{"unused",d::LogicalType::INTEGER}});auto root=planning_node<c::AttributeReference>("container",container);
    auto exploded=planning_node<c::Explode>(field(root,0));auto output=schema_relation(c::PlanSchema{exploded->element_schema_annotations()->fields()})->output();auto leaf=planning_node<c::LocalRelation>(Attrs{root});
    auto no_required=planning_node<c::Generate>(exploded,std::vector<int32_t>{0},false,std::nullopt,output,leaf);
    auto required=planning_node<c::Generate>(exploded,std::vector<int32_t>{},false,std::nullopt,output,leaf);
    check(planning_node<c::GeneratorNestedColumnAliasing>()->unapply(no_required).has_value()&&!planning_node<c::GeneratorNestedColumnAliasing>()->unapply(required),"bare Generate protects required child output as whole roots");
    c::NestedColumnAliasingOptions expressions_only;expressions_only.nested_schema_pruning_enabled=false;
    check(!planning_node<c::GeneratorNestedColumnAliasing>(expressions_only)->unapply(no_required),"bare Generate requires schema switch, not expressions-only switch");
    auto map_input=planning_node<c::AttributeReference>("map_items",d::LogicalType::MAP(d::LogicalType::INTEGER,f.type));
    auto map_gen=planning_node<c::Explode>(map_input);auto map_out=schema_relation(c::PlanSchema{map_gen->element_schema_annotations()->fields()})->output();
    auto map_plan=planning_node<c::Generate>(map_gen,std::vector<int32_t>{0},false,std::nullopt,map_out,planning_node<c::LocalRelation>(Attrs{map_input}));
    auto map_project=project({named(field(map_out.back(),0))},map_plan);
    auto map_result=planning_cast<const c::Project>(*planning_node<c::GeneratorNestedColumnAliasing>()->unapply(map_project));
    check(planning_cast<const c::Generate>(map_result->child())->generator()->fast_equals(*map_gen),"MAP output extraction never moves into Explode input");
    for(const auto &inner_type:std::vector<d::LogicalType>{d::LogicalType::LIST(f.type),d::LogicalType::ARRAY(f.type,2)}) {
        auto nested_input=planning_node<c::AttributeReference>("nested_items",d::LogicalType::LIST(inner_type));auto nested_gen=planning_node<c::Explode>(nested_input);
        auto nested_out=schema_relation(c::PlanSchema{nested_gen->element_schema_annotations()->fields()})->output();
        auto nested_plan=planning_node<c::Generate>(nested_gen,std::vector<int32_t>{0},false,std::nullopt,nested_out,planning_node<c::LocalRelation>(Attrs{nested_input}));
        auto extraction=planning_node<c::GetArrayStructFields>(nested_out[0],c::StructField{"MixedCase",d::LogicalType::INTEGER,true,{}},0,3,true);
        auto result=planning_cast<const c::Project>(*planning_node<c::GeneratorNestedColumnAliasing>()->unapply(project({named(extraction)},nested_plan)));
        check(planning_cast<const c::Generate>(result->child())->generator()->fast_equals(*nested_gen),"array-of-array guard includes native LIST and fixed ARRAY");
    }
    auto stack=f.compiler.bind_stack(planning_node<c::Stack>(c::Expression::Children{planning_node<c::Literal>(d::Value::INTEGER(2)),field(f.s,0),field(f.s,0)}));
    auto stack_out=schema_relation(c::PlanSchema{stack->element_schema_annotations()->fields()})->output();
    auto stack_plan=planning_node<c::Generate>(stack,std::vector<int32_t>{0},false,std::nullopt,stack_out,planning_node<c::LocalRelation>(Attrs{f.s}));
    auto stack_result=planning_cast<const c::Generate>(*planning_node<c::GeneratorNestedColumnAliasing>()->unapply(stack_plan));
    check(stack_result->resolved()&&dynamic_cast<const c::Project *>((&*stack_result->child()))&&planning_cast<const c::Stack>(stack_result->generator())->binding_matches_input(),"Stack input aliases preserve native control binding and remain resolved");
    auto bad=c::TypeAnnotations::native_empty(d::LogicalType::STRUCT({{"wrong",d::LogicalType::VARCHAR}}));
    rejects([&]{c::ExtractValue::apply(fixture.input,planning_node<c::Literal>(d::Value("MixedCase")),[](const auto &a,const auto &b){return a==b;},true,bad);},"annotation");
}
class Input final:public e::LeafExecNode {
    using Stored=c::FieldCodec<Attrs>::Stored;
    struct GCArgs{GCBase base;std::tuple<Stored> fields;};friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Attrs output){return {{capture_origin(),prepare_children(access,{})},{c::FieldCodec<Attrs>::store(access,std::move(output))}};}
public:
    Input(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExecNode(access,std::move(args.base)),fields_(std::move(args.fields)){}
    Attributes output()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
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
private:c::PlanningFields<Stored> fields_;
};
class Inputs final:public e::SparkStrategy {
public:using Bindings=std::vector<std::pair<Plan,e::SparkPlan::Ptr>>;
private:
    using Stored=c::FieldCodec<Bindings>::Stored;
    struct GCArgs{std::tuple<Stored> fields;};friend struct c::NodeFactory<Inputs>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Bindings values){return {{c::FieldCodec<Bindings>::store(access,std::move(values))}};}
public:
    Inputs(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    Candidates apply(const Plan &logical)const override{auto access=c::CurrentAccess::get();for(const auto &binding:c::FieldRead<Stored>::read(access,fields_.get<0>()))if(binding.first==logical)return {binding.second};return {};}
    void Trace(cppgc::Visitor *visitor)const override{SparkStrategy::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<Stored> fields_;
};
class Planner final:public e::SparkPlanner {
    using Stored=c::FieldCodec<std::vector<StrategyPtr>>::Stored;
    struct GCArgs{std::tuple<Stored> fields;};friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,std::vector<StrategyPtr> values){return {{c::FieldCodec<std::vector<StrategyPtr>>::store(access,std::move(values))}};}
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    std::vector<StrategyPtr> strategies()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<Stored> fields_;
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const lemo::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

std::vector<std::string> execute_task(Fixture &f,const Plan &logical,const Rows &rows,bool ordered=false) {
    auto physical_input=planning_node<Input>(f.leaf->output());auto inputs=planning_node<Inputs>(Inputs::Bindings{{f.leaf,physical_input}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});
    auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;int builds=0;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};
    lemo::NativeTaskInputBinding input{physical_input,[&](d::Connection &,const auto &allocate){++builds;return native_values(f.leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{input},options);native->ResolveOperatorTypes();
    check(builds==1,"complete native Task builds input exactly once without ordinary-operator materialization");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    std::vector<std::string> bag;for(size_t row=0;row<result->RowCount();++row){std::string value;for(size_t col=0;col<result->ColumnCount();++col){if(col)value+='|';auto v=result->Collection().GetValue(col,row);value+=v.IsNull()?"NULL":v.ToString();}bag.push_back(std::move(value));}
    if(!ordered)std::sort(bag.begin(),bag.end());return bag;
}
void native_equivalence(Fixture &f) {
    auto original=project({named(field(f.s,0,"MixedCase"))},f.sort(f.leaf));auto optimized=*planning_node<c::NestedColumnAliasing>()->unapply(original);
    Rows rows{{f.scalar("{'MixedCase':1,'unused':9,'nested':{'a':2,'b':3}}"),3},{f.scalar("{'MixedCase':NULL,'unused':4,'nested':{'a':NULL,'b':5}}"),1},{d::Value(f.type),2},{f.scalar("{'MixedCase':1,'unused':9,'nested':{'a':2,'b':3}}"),4}};
    const std::vector<std::string> expected{"NULL","NULL","1","1"};
    check(execute_task(f,original,rows,true)==expected && execute_task(f,optimized,rows,true)==expected,"native complete Sort/Project Task preserves order, duplicates and null structs after alias rewrite");
    auto original_nested=project({named(field(field(f.s,2),0))},f.sort(f.leaf));auto optimized_nested=*planning_node<c::NestedColumnAliasing>()->unapply(original_nested);
    const std::vector<std::string> nested_expected{"NULL","NULL","2","2"};
    check(execute_task(f,original_nested,rows,true)==nested_expected && execute_task(f,optimized_nested,rows,true)==nested_expected,"native complete Task preserves nested path semantics");
}
} // namespace

TEST(CatalystNestedColumnAliasing, RootAndPathIdentity) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        root_and_path_identity(f);
    });
}

TEST(CatalystNestedColumnAliasing, OrdinaryRewrites) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        ordinary_rewrites(f);
    });
}

TEST(CatalystNestedColumnAliasing, GeneratorRewrites) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        generator_rewrites(f);
    });
}

TEST(CatalystNestedColumnAliasing, NativeEquivalence) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_equivalence(f);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
