#include "cspark/catalyst/optimizer/nested_column_aliasing.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/expressions/collection_operations.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/lambda_function.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/spark_task/region.hpp"
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <algorithm>
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace e=cspark::execution;namespace d=duckdb;
using Plan=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
using Rows=std::vector<std::vector<d::Value>>;
void check(bool v,const char *message){if(!v)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *message){try{f();}catch(const std::exception &ex){if(std::string(ex.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected nested alias rejection");}
auto field(Expr child,int index,std::optional<std::string> name={}){return std::make_shared<c::GetStructField>(std::move(child),index,std::move(name));}
auto named(Expr expression,const char *name="out"){return std::make_shared<c::Alias>(std::move(expression),name);}
auto project(c::Project::ProjectList list,Plan child){return std::make_shared<c::Project>(std::move(list),std::move(child));}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    d::LogicalType inner=d::LogicalType::STRUCT({{"a",d::LogicalType::INTEGER},{"b",d::LogicalType::INTEGER}});
    d::LogicalType type=d::LogicalType::STRUCT({{"MixedCase",d::LogicalType::INTEGER},{"unused",d::LogicalType::INTEGER},{"nested",inner}});
    std::shared_ptr<c::AttributeReference> s=std::make_shared<c::AttributeReference>("s",type),v=std::make_shared<c::AttributeReference>("v",d::LogicalType::INTEGER);
    std::shared_ptr<c::LocalRelation> leaf=std::make_shared<c::LocalRelation>(Attrs{s,v});
    auto sort(Plan child){return std::make_shared<c::Sort>(c::SortOrder::Ordering{std::make_shared<c::SortOrder>(v,c::SortDirection::ascending())},false,std::move(child));}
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
    auto middle=std::make_shared<c::Coalesce>(c::Expression::Children{parent,parent});auto top=field(middle,0);
    auto inside=N::get_attribute_to_extract_values({top},{});
    check(inside.size()==1&&inside.begin()->second[0]->fast_equals(*parent),"unsupported intervening expression retains innermost legal extraction");
    auto other=std::make_shared<c::AttributeReference>("other",f.type);auto multi=field(std::make_shared<c::Coalesce>(c::Expression::Children{f.s,other}),0);
    check(N::get_attribute_to_extract_values({multi},{}).empty(),"cross-root expression cannot become a single root extractor");
    auto lambda=std::make_shared<c::NamedLambdaVariable>("lambda",f.type,true);
    check(N::get_attribute_to_extract_values({field(lambda,0)},{}).empty(),"lambda variable cannot be aliased as an attribute root");
    auto arrays=std::make_shared<c::AttributeReference>("arrays",d::LogicalType::LIST(f.type));
    auto aggregate=cspark::bind_native_first(f.connection,arrays,false)->to_aggregate_expression();
    auto aggregate_field=field(std::make_shared<c::GetArrayItem>(aggregate,std::make_shared<c::Literal>(d::Value::INTEGER(0))),0);
    check(N::get_attribute_to_extract_values({aggregate_field},{}).empty(),"actual AggregateFunction inside extraction cannot move into Project");
    auto map_type=d::LogicalType::MAP(d::LogicalType::VARCHAR,f.type);auto map=std::make_shared<c::AttributeReference>("m",map_type);
    auto array_field=std::make_shared<c::GetArrayStructFields>(std::make_shared<c::MapValues>(map),c::StructField{"MixedCase",d::LogicalType::INTEGER,true,{}},0,3,true);
    check(N::get_attribute_to_extract_values({array_field},{}).size()==1,"MapValues is accepted array-field extractor root");
}
void ordinary_rewrites(Fixture &f) {
    c::NestedColumnAliasing rule;auto source=project({named(field(f.s,0,"MixedCase"))},f.sort(f.leaf));
    auto result=rule.unapply(source);check(result.has_value(),"Project Sort partial fields eligible");
    auto upper=std::dynamic_pointer_cast<const c::Project>(*result);auto sort=std::dynamic_pointer_cast<const c::Sort>(upper->child());auto lower=std::dynamic_pointer_cast<const c::Project>(sort->child());
    auto alias=std::dynamic_pointer_cast<const c::Alias>(lower->project_list()[0]);
    check(alias&&alias->name()=="_extract_MixedCase"&&alias->child()->fast_equals(*field(f.s,0,"MixedCase"))&&lower->project_list()[1]==f.v,"new projections preserve field case and untouched child output order");
    check(upper->project_list()[0]->references()==c::AttributeSet(alias->to_attribute()),"upper references new field alias by ExprId");
    c::NestedColumnAliasingOptions off;off.nested_schema_pruning_enabled=false;
    check(!c::NestedColumnAliasing(off).unapply(source),"ordinary helper is controlled by schema flag independently");
    auto condition=std::make_shared<c::IsNotNull>(field(f.s,0));
    auto special=project({named(field(f.s,0))},std::make_shared<c::Filter>(condition,f.sort(f.leaf)));
    auto filtered=std::dynamic_pointer_cast<const c::Project>(*rule.unapply(special));auto filter=std::dynamic_pointer_cast<const c::Filter>(filtered->child());
    check(filter&&dynamic_cast<const c::Project *>(filter->child().get())&&filter->condition()->references().size()==1,"special Project Filter supported-node shape replaces condition and child projection");
    check(!rule.unapply(project({named(field(f.s,0))},std::make_shared<c::Filter>(condition,f.leaf))),"Filter is not added to generic project-push whitelist");
    auto aggregate=std::make_shared<c::Aggregate>(c::Expression::Children{field(f.s,0)},c::Aggregate::AggregateList{named(field(f.s,0))},f.leaf);
    auto aggregated=std::dynamic_pointer_cast<const c::Aggregate>(*rule.unapply(aggregate));
    check(dynamic_cast<const c::Project *>(aggregated->child().get())&&aggregated->grouping_expressions()[0]->references().subset_of(aggregated->child()->output_set()),"bare Aggregate rewrites fields and inserts child projection");
    auto output=std::make_shared<c::AttributeReference>("expanded",d::LogicalType::INTEGER);
    auto expand=std::make_shared<c::Expand>(c::Expand::Projections{{field(f.s,0)}},Attrs{output},f.leaf);
    check(rule.unapply(expand).has_value(),"bare Expand is direct pruning target");
}
struct GeneratorCase {std::shared_ptr<c::AttributeReference> input;std::shared_ptr<c::LocalRelation> leaf;std::shared_ptr<c::Generate> generate;};
GeneratorCase generator_case(Fixture &f,bool annotations=true,bool positional=false) {
    const auto array=d::LogicalType::LIST(f.type);
    auto input=std::make_shared<c::AttributeReference>("items",array,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},annotations?c::TypeAnnotations::native_empty(array):c::TypeAnnotationsPtr{});
    auto leaf=std::make_shared<c::LocalRelation>(Attrs{input});std::shared_ptr<const c::Generator> generator=positional?std::shared_ptr<const c::Generator>(std::make_shared<c::PosExplode>(input)):std::shared_ptr<const c::Generator>(std::make_shared<c::Explode>(input));
    auto output=c::LocalRelation::from_schema(c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
    for(auto &attribute:output)attribute=std::make_shared<c::AttributeReference>(std::string("user_")+attribute->name(),attribute->data_type(),false,c::MetadataBuilder().put("old",true).build(),attribute->expr_id(),std::vector<std::string>{"old"},attribute->type_annotations());
    auto generate=std::make_shared<c::Generate>(generator,std::vector<int32_t>{0},true,std::optional<std::string>{"q"},output,leaf);
    return {input,leaf,generate};
}
void generator_rewrites(Fixture &f) {
    for(bool supplied:{true,false})for(bool positional:{true,false}) {
        auto fixture=generator_case(f,supplied,positional);auto generated=fixture.generate->qualified_generator_output().back();
        auto original=project({named(field(generated,0,"MixedCase"))},fixture.generate);
        check(original->resolved(),"input generator fixture must be a resolved plan");
        auto rewritten=c::GeneratorNestedColumnAliasing().unapply(original);check(rewritten.has_value(),"single generator struct field rewrites");
        auto p=std::dynamic_pointer_cast<const c::Project>(*rewritten);auto g=std::dynamic_pointer_cast<const c::Generate>(p->child());const auto &out=g->generator_output().back();
        check(out->data_type()==d::LogicalType::INTEGER&&out->expr_id()==generated->expr_id()&&out->name()==generated->name(),"generator output type changes but old ExprId/name survive");
        check(out->nullable()&&out->qualifier().empty()&&!out->metadata().contains("old")&&g->qualified_generator_output().back()->qualifier()==std::vector<std::string>{"q"},"new schema owns nullable/metadata and raw qualifier resets before Generate reapplies qualifier/outer");
        check(dynamic_cast<const c::GetArrayStructFields *>(g->generator()->children()[0].get())&&p->project_list()[0]->references().contains(*g->output().back()),"field path becomes array extraction and top field becomes generated scalar attribute");
        check(p->resolved(),"rewritten plan remains resolved, including unknown original input annotations");
        for(bool schema:{true,false})for(bool expressions:{true,false}) {
            c::NestedColumnAliasingOptions options;options.nested_schema_pruning_enabled=schema;options.nested_pruning_on_expressions=expressions;
            check(c::GeneratorNestedColumnAliasing(options).unapply(original).has_value()==(schema||expressions),"Project Generate uses OR of two independent switches");
        }
    }
    auto fixture=generator_case(f);auto generated=fixture.generate->qualified_generator_output().back();
    auto multiple=project({named(field(generated,0)),named(field(generated,1),"second")},fixture.generate);
    auto kept=std::dynamic_pointer_cast<const c::Project>(*c::GeneratorNestedColumnAliasing().unapply(multiple));auto g=std::dynamic_pointer_cast<const c::Generate>(kept->child());
    check(g->generator_output().back()->data_type()==f.type,"multiple generator output fields remain unpushed");
    auto inline_input=std::make_shared<c::AttributeReference>("inlines",d::LogicalType::LIST(d::LogicalType::STRUCT({{"part",f.type},{"other",d::LogicalType::INTEGER}})));
    auto inline_gen=std::make_shared<c::Inline>(inline_input);auto inline_out=c::LocalRelation::from_schema(c::PlanSchema{inline_gen->element_schema_annotations()->fields()})->output();
    auto inline_leaf=std::make_shared<c::LocalRelation>(Attrs{inline_input});auto inline_plan=std::make_shared<c::Generate>(inline_gen,std::vector<int32_t>{0},false,std::nullopt,inline_out,inline_leaf);
    auto inline_project=project({named(field(inline_out[0],0))},inline_plan);
    auto inline_result=std::dynamic_pointer_cast<const c::Project>(*c::GeneratorNestedColumnAliasing().unapply(inline_project));
    check(std::dynamic_pointer_cast<const c::Generate>(inline_result->child())->generator()->fast_equals(*inline_gen),"Inline is eligible for input pruning but not Explode output path rewriting");
    auto container=d::LogicalType::STRUCT({{"items",d::LogicalType::LIST(f.type)},{"unused",d::LogicalType::INTEGER}});auto root=std::make_shared<c::AttributeReference>("container",container);
    auto exploded=std::make_shared<c::Explode>(field(root,0));auto output=c::LocalRelation::from_schema(c::PlanSchema{exploded->element_schema_annotations()->fields()})->output();auto leaf=std::make_shared<c::LocalRelation>(Attrs{root});
    auto no_required=std::make_shared<c::Generate>(exploded,std::vector<int32_t>{0},false,std::nullopt,output,leaf);
    auto required=std::make_shared<c::Generate>(exploded,std::vector<int32_t>{},false,std::nullopt,output,leaf);
    check(c::GeneratorNestedColumnAliasing().unapply(no_required).has_value()&&!c::GeneratorNestedColumnAliasing().unapply(required),"bare Generate protects required child output as whole roots");
    c::NestedColumnAliasingOptions expressions_only;expressions_only.nested_schema_pruning_enabled=false;
    check(!c::GeneratorNestedColumnAliasing(expressions_only).unapply(no_required),"bare Generate requires schema switch, not expressions-only switch");
    auto map_input=std::make_shared<c::AttributeReference>("map_items",d::LogicalType::MAP(d::LogicalType::INTEGER,f.type));
    auto map_gen=std::make_shared<c::Explode>(map_input);auto map_out=c::LocalRelation::from_schema(c::PlanSchema{map_gen->element_schema_annotations()->fields()})->output();
    auto map_plan=std::make_shared<c::Generate>(map_gen,std::vector<int32_t>{0},false,std::nullopt,map_out,std::make_shared<c::LocalRelation>(Attrs{map_input}));
    auto map_project=project({named(field(map_out.back(),0))},map_plan);
    auto map_result=std::dynamic_pointer_cast<const c::Project>(*c::GeneratorNestedColumnAliasing().unapply(map_project));
    check(std::dynamic_pointer_cast<const c::Generate>(map_result->child())->generator()->fast_equals(*map_gen),"MAP output extraction never moves into Explode input");
    for(const auto &inner_type:std::vector<d::LogicalType>{d::LogicalType::LIST(f.type),d::LogicalType::ARRAY(f.type,2)}) {
        auto nested_input=std::make_shared<c::AttributeReference>("nested_items",d::LogicalType::LIST(inner_type));auto nested_gen=std::make_shared<c::Explode>(nested_input);
        auto nested_out=c::LocalRelation::from_schema(c::PlanSchema{nested_gen->element_schema_annotations()->fields()})->output();
        auto nested_plan=std::make_shared<c::Generate>(nested_gen,std::vector<int32_t>{0},false,std::nullopt,nested_out,std::make_shared<c::LocalRelation>(Attrs{nested_input}));
        auto extraction=std::make_shared<c::GetArrayStructFields>(nested_out[0],c::StructField{"MixedCase",d::LogicalType::INTEGER,true,{}},0,3,true);
        auto result=std::dynamic_pointer_cast<const c::Project>(*c::GeneratorNestedColumnAliasing().unapply(project({named(extraction)},nested_plan)));
        check(std::dynamic_pointer_cast<const c::Generate>(result->child())->generator()->fast_equals(*nested_gen),"array-of-array guard includes native LIST and fixed ARRAY");
    }
    auto stack=f.compiler.bind_stack(std::make_shared<c::Stack>(c::Expression::Children{std::make_shared<c::Literal>(d::Value::INTEGER(2)),field(f.s,0),field(f.s,0)}));
    auto stack_out=c::LocalRelation::from_schema(c::PlanSchema{stack->element_schema_annotations()->fields()})->output();
    auto stack_plan=std::make_shared<c::Generate>(stack,std::vector<int32_t>{0},false,std::nullopt,stack_out,std::make_shared<c::LocalRelation>(Attrs{f.s}));
    auto stack_result=std::dynamic_pointer_cast<const c::Generate>(*c::GeneratorNestedColumnAliasing().unapply(stack_plan));
    check(stack_result->resolved()&&dynamic_cast<const c::Project *>(stack_result->child().get())&&std::dynamic_pointer_cast<const c::Stack>(stack_result->generator())->binding_matches_input(),"Stack input aliases preserve native control binding and remain resolved");
    auto bad=c::TypeAnnotations::native_empty(d::LogicalType::STRUCT({{"wrong",d::LogicalType::VARCHAR}}));
    rejects([&]{c::ExtractValue::apply(fixture.input,std::make_shared<c::Literal>(d::Value("MixedCase")),[](const auto &a,const auto &b){return a==b;},true,bad);},"annotation");
}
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

std::vector<std::string> execute_task(Fixture &f,const Plan &logical,const Rows &rows,bool ordered=false) {
    auto physical_input=std::make_shared<Input>(f.leaf->output());auto inputs=std::make_shared<Inputs>();inputs->bindings={{f.leaf,physical_input}};
    auto planner=std::make_shared<Planner>();planner->configured={inputs,std::make_shared<e::BasicOperators>()};
    auto prepared=e::exchange::EnsureRequirements().apply(planner->plan(logical).next());
    uint64_t next=1000;int builds=0;cspark::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};
    cspark::NativeTaskInputBinding input{physical_input,[&](d::Connection &,const auto &allocate){++builds;return native_values(f.leaf->output(),rows,allocate);}};
    auto native=cspark::compile_native_task_region(f.connection,prepared,{input},options);native->ResolveOperatorTypes();
    check(builds==1,"complete native Task builds input exactly once without ordinary-operator materialization");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    std::vector<std::string> bag;for(size_t row=0;row<result->RowCount();++row){std::string value;for(size_t col=0;col<result->ColumnCount();++col){if(col)value+='|';auto v=result->Collection().GetValue(col,row);value+=v.IsNull()?"NULL":v.ToString();}bag.push_back(std::move(value));}
    if(!ordered)std::sort(bag.begin(),bag.end());return bag;
}
void native_equivalence(Fixture &f) {
    auto original=project({named(field(f.s,0,"MixedCase"))},f.sort(f.leaf));auto optimized=*c::NestedColumnAliasing().unapply(original);
    Rows rows{{f.scalar("{'MixedCase':1,'unused':9,'nested':{'a':2,'b':3}}"),3},{f.scalar("{'MixedCase':NULL,'unused':4,'nested':{'a':NULL,'b':5}}"),1},{d::Value(f.type),2},{f.scalar("{'MixedCase':1,'unused':9,'nested':{'a':2,'b':3}}"),4}};
    check(execute_task(f,original,rows,true)==execute_task(f,optimized,rows,true),"native complete Sort/Project Task preserves order, duplicates and null structs after alias rewrite");
    auto original_nested=project({named(field(field(f.s,2),0))},f.sort(f.leaf));auto optimized_nested=*c::NestedColumnAliasing().unapply(original_nested);
    check(execute_task(f,original_nested,rows,true)==execute_task(f,optimized_nested,rows,true),"native complete Task preserves nested path semantics");
}
} // namespace
int main(){try{Fixture f;root_and_path_identity(f);ordinary_rewrites(f);generator_rewrites(f);native_equivalence(f);std::cout<<"Nested alias identity, config, generator schema and native Task contracts passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
