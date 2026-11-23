#include "cspark/native_planning/catalyst_callable.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/catalyst/analysis/cleanup_aliases.hpp"
#include "cspark/catalyst/plans/logical/object.hpp"
#include "cspark/catalyst/plans/logical/unpivot.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d=duckdb;
void check(bool b,const char*s){if(!b)throw std::runtime_error(s);}
template<class F>void rejects(F f){try{f();}catch(const std::exception&){return;}throw std::runtime_error("expected callable contract rejection");}
void run(){
    NativeCallablePtr func;
    {d::DuckDB original(nullptr);d::Connection c(original);func=cspark::bind_native_callable(c,"main","abs",AnnotatedType(d::LogicalType::INTEGER));}
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto native=cspark::restore_native_callable(connection,*func);
    d::DataChunk inputs;inputs.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::INTEGER});inputs.SetChildCardinality(3);
    inputs.data[0].SetValue(0,d::Value(-7));inputs.data[0].SetValue(1,d::Value(d::LogicalType::INTEGER));inputs.data[0].SetValue(2,d::Value(9));
    d::Vector output(d::LogicalType::INTEGER);
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*native);executor.ExecuteExpression(inputs,output);});
    check(output.GetValue(0).GetValue<int>()==7&&output.GetValue(1).IsNull()&&output.GetValue(2).GetValue<int>()==9,"native callable survives original engine destruction and executes in a new instance");
    auto another=cspark::bind_native_callable(connection,"main","abs",AnnotatedType(d::LogicalType::INTEGER));
    check(!func->equals(*another)&&func->identity()!=another->identity()&&func->equals(*func),"separate callable definitions retain distinct call-site identity");
    rejects([&]{cspark::bind_native_callable(connection,"main","__missing_callable",AnnotatedType(d::LogicalType::INTEGER));});
    auto a=std::make_shared<AttributeReference>("a",d::LogicalType::INTEGER);
    auto b=std::make_shared<AttributeReference>("b",d::LogicalType::INTEGER);
    auto leaf=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
    auto inner=std::make_shared<Alias>(a,"inner");auto outer=std::make_shared<Alias>(inner,"out");
    auto encoded_inner=std::make_shared<Alias>(std::make_shared<BoundReference>(0,d::LogicalType::INTEGER,true),"internal");
    auto encoded=std::make_shared<Alias>(encoded_inner,"new");
    auto append=std::make_shared<AppendColumns>(func,d::LogicalType::INTEGER,leaf->schema(),outer,AppendColumns::Serializer{encoded},leaf);
    check(append->output().size()==3&&append->output()[0]==a&&append->new_columns()[0]->expr_id()==encoded->expr_id(),"AppendColumns preserves child output then serializer columns");
    check(append->produced_attributes().empty()&&append->references().contains(*a)&&!append->references().contains(*b),"AppendColumns preserves source default production and expression references");
    check(append->expressions().size()==2&&append->expressions()[0]==outer&&append->expressions()[1]==encoded,"opaque callable is not an ordinary expression child");
    check(append->clone()->fast_equals(*append)&&append->clone()->hash_code()==append->hash_code(),"copy preserves callable identity and all fields");
    auto other=std::make_shared<AppendColumns>(another,d::LogicalType::INTEGER,leaf->schema(),outer,AppendColumns::Serializer{encoded},leaf);
    check(!append->fast_equals(*other),"same native function name is not callable identity");
    auto rewritten=std::dynamic_pointer_cast<const AppendColumns>(append->map_expressions([&](const Expression::Ptr&e)->Expression::Ptr{return e==outer?inner:e;}));
    check(rewritten->func()==func&&rewritten->argument_schema().fields==append->argument_schema().fields&&rewritten->deserializer()==inner,"expression rewrite preserves opaque callable, class and schema");
    rejects([&]{append->map_expressions([](const Expression::Ptr&){return std::make_shared<Literal>(d::Value(1));});});
    check(append->tree_pattern_bits().contains_pattern(TreePattern::APPEND_COLUMNS)&&append->deterministic(),"actual AppendColumns type and native deterministic metadata");
    auto volatile_func=cspark::bind_native_callable(connection,"main","setseed",AnnotatedType(d::LogicalType::DOUBLE));
    auto volatile_append=std::make_shared<AppendColumns>(volatile_func,d::LogicalType::DOUBLE,leaf->schema(),outer,AppendColumns::Serializer{},leaf);
    const LogicalPlan &generic=*volatile_append;check(!generic.deterministic(),"native volatile callable is visible through QueryPlan virtual property");
    CleanupAliases cleanup;
    check(cleanup.apply(append)==append,"actual AppendColumns branch protects its encoder expressions");
    auto project=std::make_shared<Project>(Project::ProjectList{outer},leaf);
    auto clean_project=std::dynamic_pointer_cast<const Project>(cleanup.apply(project));
    auto cleaned_alias=std::dynamic_pointer_cast<const Alias>(clean_project->project_list()[0]);
    check(cleaned_alias&&cleaned_alias->child()==a&&cleaned_alias->expr_id()==outer->expr_id(),"Project retains top Alias and trims nested Alias");
    check(cleanup.apply(clean_project)->fast_equals(*clean_project),"cleanup reaches a structural fixed point; source constructs a fresh Project");
    auto obj=std::make_shared<AttributeReference>("obj",d::LogicalType::INTEGER);
    auto producer=std::make_shared<DeserializeToObject>(outer,obj,project);
    auto cleaned_producer=std::dynamic_pointer_cast<const DeserializeToObject>(cleanup.apply(producer));
    check(cleaned_producer->deserializer()==outer&&cleaned_producer->child()!=project,"ObjectProducer protects local expressions while children still clean");
    auto consumer=std::make_shared<SerializeFromObject>(SerializeFromObject::Serializer{encoded},producer);
    auto cleaned_consumer=std::dynamic_pointer_cast<const SerializeFromObject>(cleanup.apply(consumer));
    check(cleaned_consumer->serializer()[0]==encoded&&cleaned_consumer->child()!=producer,"ObjectConsumer branch protects local encoder fields only");
    auto aggregate=std::make_shared<Aggregate>(LogicalPlan::Expressions{inner},Aggregate::AggregateList{outer},leaf);
    auto clean_aggregate=std::dynamic_pointer_cast<const Aggregate>(cleanup.apply(aggregate));
    check(clean_aggregate->grouping_expressions()[0]==a&&std::dynamic_pointer_cast<const Alias>(clean_aggregate->aggregate_expressions()[0])->child()==a,"Aggregate trims groups fully and retains top output Alias");
    auto order=std::make_shared<SortOrder>(inner,SortDirection::ascending());
    auto window=std::make_shared<Window>(Window::WindowExpressions{outer},LogicalPlan::Expressions{inner},SortOrder::Ordering{order},leaf);
    auto clean_window=std::dynamic_pointer_cast<const Window>(cleanup.apply(window));
    check(clean_window->partition_spec()[0]==a&&clean_window->order_spec()[0]->child()==a&&std::dynamic_pointer_cast<const Alias>(clean_window->window_expressions()[0])->child()==a,"Window treats named output, partition and SortOrder fields separately");
    auto metrics=std::make_shared<CollectMetrics>("m",CollectMetrics::Metrics{outer},leaf,42);
    auto clean_metrics=std::dynamic_pointer_cast<const CollectMetrics>(cleanup.apply(metrics));
    check(clean_metrics->dataframe_id()==42&&clean_metrics->name()=="m"&&std::dynamic_pointer_cast<const Alias>(clean_metrics->metrics()[0])->child()==a,"CollectMetrics retains source parameters");
    auto up=std::make_shared<Unpivot>(Unpivot::NamedList{outer},Unpivot::Values{{outer},{outer}},Unpivot::Aliases{std::string("x"),{}},"v",std::vector<std::string>{"x"},leaf);
    auto clean_up=std::dynamic_pointer_cast<const Unpivot>(cleanup.apply(up));
    check(clean_up->aliases()==up->aliases()&&clean_up->values()->size()==2&&std::dynamic_pointer_cast<const Alias>(clean_up->ids()->at(0))->child()==a,"Unpivot retains optional nested shape and top aliases");
    auto filter=std::make_shared<Filter>(std::make_shared<IsNotNull>(outer),leaf);
    auto clean_filter=std::dynamic_pointer_cast<const Filter>(cleanup.apply(filter));
    check(clean_filter->condition()->children()[0]==inner,"source down traversal removes the matched Alias once and visits replacement children");
    auto twice_filter=std::dynamic_pointer_cast<const Filter>(cleanup.apply(clean_filter));
    check(twice_filter->condition()->children()[0]==a,"subsequent rule application removes the remaining top Alias");
    auto multi=std::make_shared<MultiAlias>(inner,std::vector<std::string>{"x","y"});
    auto multi_filter=std::make_shared<Filter>(std::make_shared<IsNotNull>(multi),leaf);
    auto cleaned_multi_filter=std::dynamic_pointer_cast<const Filter>(cleanup.apply(multi_filter));
    auto kept_multi=std::dynamic_pointer_cast<const MultiAlias>(cleaned_multi_filter->condition()->children()[0]);
    check(kept_multi&&kept_multi->child()==a,"default branch preserves MultiAlias itself while removing Alias children");
    auto field_alias=std::make_shared<Alias>(inner,"field",ExprId::new_expr_id(),std::vector<std::string>{},MetadataBuilder().put("keep",true).build());
    cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({a,b}));
    auto structure=compiler.bind_named_struct(std::make_shared<CreateNamedStruct>(Expression::Children{std::make_shared<Literal>(d::Value("field")),field_alias}));
    auto struct_project=std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(structure,"s")},leaf);
    auto clean_struct_project=std::dynamic_pointer_cast<const Project>(cleanup.apply(struct_project));
    check(clean_struct_project->schema().fields==struct_project->schema().fields,"struct metadata survives CleanupAliases via actual CreateNamedStruct branch");
    auto analyzed=std::make_shared<Project>(Project::ProjectList{outer},leaf);analyzed->set_analyzed();check(cleanup.apply(analyzed)==analyzed,"analyzed subtree skipped");
    PlanSchema duplicate{{{"a",d::LogicalType::INTEGER,true,{},{}},{"A",d::LogicalType::INTEGER,true,{},{}}}};
    check(d::StructType::IsUnnamed(duplicate.data_type())&&duplicate.fields[1].name=="A","duplicate Schema native view satisfies engine TUPLE invariant while preserving logical names");
}
}
int main(){try{run();std::cout<<"Native callable and alias cleanup contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
