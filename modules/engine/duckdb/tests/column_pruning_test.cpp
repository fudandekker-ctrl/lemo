#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/column_pruning.hpp"
#include "lemo/catalyst/optimizer/collapse_project.hpp"
#include "lemo/catalyst/optimizer/remove_noop_operators.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "lemo/catalyst/plans/logical/merge_rows.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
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
using Plan=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool v,const char *m){if(!v)throw std::runtime_error(m);}
template<class F>void rejects(F f,const char *text){try{f();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected pruning contract rejection");}
auto schema_relation(c::PlanSchema schema){auto access=c::CurrentAccess::get();return c::LocalRelation::from_schema(access,schema);}
auto attr(const char *name,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,std::move(type));}
auto project(c::Project::ProjectList fields,Plan child){return planning_node<c::Project>(std::move(fields),std::move(child));}
struct Fixture{d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};e::PlanningBorrow<const c::AttributeReference>a=attr("a"),b=attr("b"),c=attr("c");e::PlanningBorrow<const c::LocalRelation>leaf=planning_node<c::LocalRelation>(Attrs{a,b,c});};
void merge_metadata(Fixture &f) {
    auto truth=c::Literal::true_literal();auto keep=planning_node<c::MergeRows::Keep>(truth,c::Expression::Children{f.a,f.b});
    auto discard=planning_node<c::MergeRows::Discard>(truth);auto split=planning_node<c::MergeRows::Split>(truth,c::Expression::Children{f.a},c::Expression::Children{f.b,f.c});
    check(keep->children().size()==3&&keep->outputs().size()==1&&discard->outputs().empty()&&split->outputs().size()==2,"source instruction children and output groups");
    for(const Expr &i:std::vector<Expr>{keep,discard,split}){check(!i->nullable()&&!i->foldable()&&i->data_type()==d::LogicalType::SQLNULL&&dynamic_cast<const c::detail::UnevaluableMarker *>((&*i)),"instruction is real Unevaluable metadata, not executable value kernel");auto clone=i->clone();check(clone->fast_equals(*i)&&clone->hash_code()==i->hash_code(),"instruction structural clone");}
    auto boundary=planning_node<c::MergeRows::Split>(truth,c::Expression::Children{f.a,f.b},c::Expression::Children{f.c});
    check(!split->fast_equals(*boundary),"same flat children with different Split boundaries are distinct");
    auto copied=planning_cast<const c::MergeRows::Split>(split->with_new_children({truth,f.c,f.a,f.b}));
    check(copied->output().size()==1&&copied->output()[0]==f.c&&copied->other_output()==c::Expression::Children{f.a,f.b},"Split copy retains group boundaries");
    auto source=attr("source",d::LogicalType::BOOLEAN),target=attr("target",d::LogicalType::BOOLEAN),row1=attr("__ROW_ID",d::LogicalType::BIGINT),row2=attr("__row_id",d::LogicalType::BIGINT),produced=attr("new_output");
    auto leaf=planning_node<c::LocalRelation>(Attrs{source,target,f.a,f.b,f.c,row1,row2});
    auto operation=planning_node<c::MergeRows>(source,target,c::MergeRows::Instructions{keep},c::MergeRows::Instructions{discard},c::MergeRows::Instructions{split},true,Attrs{f.a,produced},leaf);
    check(operation->instructions().size()==3&&operation->instructions()[0]==keep&&operation->instructions()[1]==discard&&operation->outputs().size()==3,"MergeRows preserves three instruction sequences and flattened output groups");
    auto refs=operation->references();check(refs.contains(*row1)&&!refs.contains(*row2)&&refs.contains(*source)&&refs.contains(*target)&&!refs.contains(*produced)&&operation->produced_attributes()==c::AttributeSet(produced),"ROW_ID uses first resolver match, and produced fields are excluded from input references");
    auto clone=operation->clone();check(clone->fast_equals(*operation)&&clone->hash_code()==operation->hash_code(),"MergeRows clone retains all groups, output and options");
    auto missing=planning_cast<const c::MergeRows>(operation->with_new_children({f.leaf}));rejects([&]{missing->references();},"Cannot find row ID attr");
    auto unchecked=planning_node<c::MergeRows>(truth,truth,c::MergeRows::Instructions{},c::MergeRows::Instructions{},c::MergeRows::Instructions{},false,Attrs{f.a},f.leaf);
    check(unchecked->references()==c::AttributeSet(f.a),"cardinality disabled does not request row ID");
    c::MergeRows::Options sensitive;sensitive.case_sensitive=true;
    auto exact=planning_node<c::MergeRows>(truth,truth,c::MergeRows::Instructions{},c::MergeRows::Instructions{},c::MergeRows::Instructions{},true,Attrs{},leaf,sensitive);
    check(exact->references().contains(*row2)&&!exact->references().contains(*row1),"case-sensitive query snapshot changes resolver match without hardcoded case fold");
    auto small=planning_node<c::MergeRows>(truth,truth,c::MergeRows::Instructions{planning_node<c::MergeRows::Keep>(truth,c::Expression::Children{f.a})},c::MergeRows::Instructions{},c::MergeRows::Instructions{},true,Attrs{produced},leaf);
    auto pruned=planning_cast<const c::MergeRows>(planning_node<c::ColumnPruning>()->apply(small));
    check(pruned->child()->output_set()==c::AttributeSet(f.a).added(row1)&&pruned->references().contains(*row1),"real ColumnPruning keeps implicit cardinality row ID and drops unused columns");
    rejects([&]{operation->map_expressions([&](const Expr &expression)->Expr{return expression==keep?truth:expression;});},"requires Instruction");
}
void basic_pruning(Fixture &f) {
    auto rule=planning_node<c::ColumnPruning>();
    auto lower=project({f.a,f.b,f.c},f.leaf);auto result=planning_cast<const c::Project>(rule->apply(project({f.a},lower)));
    check(planning_cast<const c::Project>(result->child())->project_list().size()==1,"nested Project output list is pruned without changing upper identity");
    auto key=planning_node<c::Alias>(f.a,"key"),extra=planning_node<c::Alias>(f.b,"extra");
    auto aggregate=planning_node<c::Aggregate>(c::Expression::Children{f.a,f.b},c::Aggregate::AggregateList{key,extra},f.leaf);
    auto aggregate_top=planning_cast<const c::Project>(rule->apply(project({key->to_attribute()},aggregate)));auto agg=planning_cast<const c::Aggregate>(aggregate_top->child());
    check(agg->aggregate_expressions().size()==1&&agg->grouping_expressions().size()==2&&agg->child()->output_set()==c::AttributeSet(f.a).added(f.b),"Aggregate output prunes separately from grouping keys and needed child inputs");
    auto expand=planning_node<c::Expand>(c::Expand::Projections{{f.a,f.b},{f.a,f.c}},Attrs{f.a,f.b},f.leaf);
    auto expanded=planning_cast<const c::Expand>(planning_cast<const c::Project>(rule->apply(project({f.a},expand)))->child());
    check(expanded->output().size()==1&&expanded->projections().size()==2&&expanded->projections()[0].size()==1&&expanded->projections()[1].size()==1&&expanded->child()->output_set()==c::AttributeSet(f.a),"Expand prunes output and every projection in the same positions");
    const auto count = lemo::bind_native_count_star(f.connection)->to_aggregate_expression();
    const auto filtered = planning_node<c::Filter>(planning_node<c::IsNotNull>(f.a), expand);
    for (const Plan &producer : std::vector<Plan>{expand, filtered, project({f.a, f.b}, expand)}) {
        const auto counted = planning_node<c::Aggregate>(c::Expression::Children{},
            c::Aggregate::AggregateList{planning_node<c::Alias>(count, "rows")}, producer);
        const auto pruned = planning_cast<const c::Aggregate>(rule->apply(counted));
        check(pruned && pruned->child()->output().empty() && pruned->references().empty() &&
            pruned->aggregate_expressions().size() == 1 && pruned->child()->exists([](const Plan &node) {
                return bool(planning_cast<const c::Expand>(node));
            }), "COUNTSTAR must prune Expand/PF outputs to a real zero-field row domain");
    }
    auto object=attr("object");auto deserialize=planning_node<c::DeserializeToObject>(f.a,object,f.leaf);
    auto deserialized=planning_cast<const c::DeserializeToObject>(rule->apply(deserialize));check(deserialized->child()->output_set()==c::AttributeSet(f.a),"DeserializeToObject inputs follow deserializer references");
}
void join_set_window_cte(Fixture &f) {
    auto rule=planning_node<c::ColumnPruning>();auto x=attr("x"),y=attr("y"),z=attr("z");auto right=planning_node<c::LocalRelation>(Attrs{x,y,z});
    for(Plan child:std::vector<Plan>{planning_node<c::Except>(f.leaf,right,true),planning_node<c::Intersect>(f.leaf,right,false),planning_node<c::Distinct>(f.leaf)}) {
        auto original=project({f.a},child);check(rule->apply(original)==original,"SetOperation/Distinct matched no-op blocks generic input pruning");
    }
    auto union_plan=planning_node<c::Union>(f.leaf,right);auto u=planning_cast<const c::Union>(planning_cast<const c::Project>(rule->apply(project({union_plan->output()[1]},union_plan)))->child());
    check(u->children()[0]->output()[0]->expr_id()==f.b->expr_id()&&u->children()[1]->output()[0]->expr_id()==y->expr_id()&&u->children()[1]->output().size()==1,"Union uses first child structural positions, not other-branch ExprIds");
    auto equality=f.compiler.bind_comparison(planning_node<c::EqualTo>(f.a,x));
    auto semi=planning_node<c::Join>(f.leaf,right,planning_node<c::LeftSemi>(),equality,c::JoinHint::NONE);auto optimized=planning_cast<const c::Join>(rule->apply(semi));
    check(optimized->left()==f.leaf&&optimized->right()->output_set()==c::AttributeSet(x),"LeftExistence prunes only right input using join references");
    auto inner=planning_node<c::Join>(f.leaf,right,planning_node<c::Inner>(),equality,c::JoinHint::NONE);
    auto inner_top=planning_cast<const c::Project>(rule->apply(project({f.b},inner)));auto join=planning_cast<const c::Join>(inner_top->child());
    check(join->left()->output_set()==c::AttributeSet(f.a).added(f.b)&&join->right()->output_set()==c::AttributeSet(x),"generic Project Join keeps condition keys on both sides");
    // Window fields here are planning metadata, not executable window kernels.
    auto w1=planning_node<c::Alias>(f.b,"w1"),w2=planning_node<c::Alias>(f.c,"w2");auto window=planning_node<c::Window>(c::Window::WindowExpressions{w1,w2},c::Expression::Children{f.a},c::SortOrder::Ordering{},f.leaf);
    auto window_top=planning_cast<const c::Project>(rule->apply(project({w1->to_attribute()},window)));auto w=planning_cast<const c::Window>(window_top->child());check(w&&w->window_expressions().size()==1&&w->window_expressions()[0]==w1,"unused window fields prune without changing selected field identity");
    auto removed=planning_cast<const c::Project>(rule->apply(project({f.a},window)));check(!dynamic_cast<const c::Window *>((&*removed->child())),"empty window expression list removes Window");
    auto def=planning_node<c::CTERelationDef>(right,400);auto cte=planning_node<c::WithCTE>(f.leaf,c::WithCTE::Definitions{def});
    auto cte_top=planning_cast<const c::Project>(rule->apply(project({f.b},cte)));auto with=planning_cast<const c::WithCTE>(cte_top->child());
    check(with->cte_defs()[0]==def&&with->plan()->output_set()==c::AttributeSet(f.b)&&def->output().size()==3,"WithCTE pruning is confined to main plan, not definitions");
}
void generator_and_cleanup(Fixture &f) {
    auto rule=planning_node<c::ColumnPruning>();auto array=attr("array",d::LogicalType::LIST(d::LogicalType::INTEGER));auto unused=attr("unused");auto leaf=planning_node<c::LocalRelation>(Attrs{array,unused});auto explode=planning_node<c::Explode>(array);
    auto generated=schema_relation(c::PlanSchema{explode->element_schema_annotations()->fields()})->output();
    auto generate=planning_node<c::Generate>(explode,std::vector<int32_t>{},false,std::nullopt,generated,leaf);
    auto p=planning_cast<const c::Project>(rule->apply(project({generated[0]},generate)));auto g=planning_cast<const c::Generate>(p->child());
    check(g->child()->output_set()==c::AttributeSet(array)&&g->unrequired_child_index()==std::vector<int32_t>{0}&&g->required_child_output().empty(),"Generate recomputes unrequired indices after child pruning");
    auto keep_input=planning_cast<const c::Project>(rule->apply(project({array,generated[0]},generate)));auto keep=planning_cast<const c::Generate>(keep_input->child());check(keep->unrequired_child_index().empty()&&keep->required_child_output()==Attrs{array},"explicitly projected generator input remains required");
    auto lower=project({f.a},f.leaf);auto condition=c::Literal::true_literal();auto base=project({f.a},planning_node<c::Filter>(condition,lower));
    check(rule->apply(lower) == lower, "projection without a filter keeps its identity");
    const auto filter_only = planning_node<c::Filter>(condition, f.leaf);
    check(rule->apply(filter_only) == filter_only, "filter without a projection keeps its identity");
    auto cleaned=planning_cast<const c::Project>(rule->apply(base));check(planning_cast<const c::Filter>(cleaned->child())->child()==f.leaf,"cleanup removes attribute-only Project beneath Filter");
    const auto right = project({unused}, leaf);
    const auto branches = planning_node<c::Join>(base, right, planning_node<c::Inner>(), condition, c::JoinHint::NONE);
    const auto joined = planning_cast<const c::Join>(rule->apply(branches));
    check(joined->left()->fast_equals(*cleaned) && joined->right() == right,
          "cleanup still visits a matching branch after top-down pruning marked it unchanged");
    auto conflict=project({f.a},planning_node<c::Filter>(planning_node<c::Exists>(planning_node<c::LocalRelation>(Attrs{f.b})),lower));
    auto protected_plan=planning_cast<const c::Project>(rule->apply(conflict));check(dynamic_cast<const c::Project *>((&*planning_cast<const c::Filter>(protected_plan->child())->child())),"subquery output conflict protects inner projection");
    auto alias=planning_node<c::Alias>(f.a,"rename",f.a->expr_id());auto alias_lower=project({alias},f.leaf);auto alias_plan=project({alias->to_attribute()},planning_node<c::Filter>(condition,alias_lower));
    auto alias_kept=planning_cast<const c::Project>(rule->apply(alias_plan));check(dynamic_cast<const c::Project *>((&*planning_cast<const c::Filter>(alias_kept->child())->child())),"cleanup requires AttributeReference, not alias even with same ExprId");
}
class Batches final:public c::RuleExecutor<c::LogicalPlan> {
    struct GCArgs{};friend struct c::NodeFactory<Batches>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:Batches(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:RuleExecutor(access){}
protected:
    std::string name()const override{return "ColumnPruningSourceSuiteBatchFixture";}
    std::vector<Batch> batches()const override{return {{"ColumnPruning",fixed_point(100),{planning_node<c::PushPredicateThroughNonJoin>(),planning_node<c::ColumnPruning>(),planning_node<c::RemoveNoopOperators>(),planning_node<c::CollapseProject>()}}};}
};
void nested_handoff(Fixture &f) {
    const auto type=d::LogicalType::STRUCT({{"keep",d::LogicalType::INTEGER},{"unused",d::LogicalType::INTEGER}});auto root=attr("root",type);
    auto leaf=planning_node<c::LocalRelation>(Attrs{root,f.b});auto field=planning_node<c::GetStructField>(root,0);
    auto build=[&]{return project({planning_node<c::Alias>(field,"selected")},planning_node<c::Sort>(c::SortOrder::Ordering{planning_node<c::SortOrder>(f.b,c::SortDirection::ascending())},false,leaf));};
    auto result=planning_cast<const c::Project>(planning_node<Batches>()->execute(build()));auto sort=planning_cast<const c::Sort>(result->child());auto projection=planning_cast<const c::Project>(sort->child());
    check(projection&&projection->project_list()[0]->name()=="_extract_keep"&&result->project_list()[0]->references().subset_of(projection->output_set()),"ColumnPruning actually consumes ordinary nested helper before generic fallback");
    const auto key = f.compiler.bind_order(planning_node<c::SortOrder>(field, c::SortDirection::ascending()));
    const auto sort_field = planning_node<c::Sort>(c::SortOrder::Ordering{key}, false, leaf);
    ASSERT_TRUE(sort_field->resolved());
    const auto only_key = planning_cast<const c::Project>(
        planning_node<c::ColumnPruning>()->apply(project({f.b}, sort_field)));
    const auto rewritten_sort = planning_cast<const c::Sort>(only_key->child());
    EXPECT_TRUE(only_key->resolved());
    ASSERT_EQ(rewritten_sort->child()->output().size(), 2U);
    EXPECT_FALSE(rewritten_sort->child()->output_set().contains(*root));
    EXPECT_EQ(rewritten_sort->child()->output().front()->name(), "_extract_keep");
    const auto whole = project({root, f.b}, sort_field);
    check(planning_node<c::ColumnPruning>()->apply(whole) == whole,
          "projecting the full struct blocks aliasing of the same sort key");
    c::NestedColumnAliasingOptions options;options.nested_schema_pruning_enabled=false;
    auto conservative=planning_cast<const c::Project>(planning_node<c::ColumnPruning>(options)->apply(build()));auto unchanged_sort=planning_cast<const c::Sort>(conservative->child());
    check(unchanged_sort->child()->output_set().contains(*root),"nested schema optimization off retains whole native struct without invalid plan");
    auto array=attr("nested_array",d::LogicalType::LIST(type));auto generator=planning_node<c::Explode>(array);auto out=schema_relation(c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
    auto generate=planning_node<c::Generate>(generator,std::vector<int32_t>{0},false,std::nullopt,out,planning_node<c::LocalRelation>(Attrs{array}));
    auto top=project({planning_node<c::Alias>(planning_node<c::GetStructField>(out[0],0),"selected")},generate);
    auto pruned=planning_cast<const c::Project>(planning_node<Batches>()->execute(top));auto g=planning_cast<const c::Generate>(pruned->child());
    check(pruned->resolved()&&g->generator_output()[0]->data_type()==d::LogicalType::INTEGER,"ColumnPruning reaches GeneratorNestedColumnAliasing and closes type replacement in real batches");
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

std::vector<std::string> execute_task(Fixture &f,const Plan &logical,const Rows &rows,bool ordered=false,std::vector<std::string> *names=nullptr) {
    auto physical_input=planning_node<Input>(f.leaf->output());auto inputs=planning_node<Inputs>(Inputs::Bindings{{f.leaf,physical_input}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});
    auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;int builds=0;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};
    lemo::NativeTaskInputBinding input{physical_input,[&](d::Connection &,const auto &allocate){++builds;return native_values(f.leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{input},options);native->ResolveOperatorTypes();
    check(builds==1,"complete native Task builds input exactly once without ordinary-operator materialization");
    if(names){
        const auto output=prepared->output();check(native->expressions.size()==output.size(),"sealed native output width differs from physical schema");
        for(size_t i=0;i<output.size();++i){auto name=native->expressions[i]->GetAlias().GetIdentifierName();check(name==output[i]->name(),"sealed native alias differs from Task output schema");names->push_back(std::move(name));}
    }
    // Fixed DuckDB LogicalPlanStatement's binder deliberately assigns colN
    // result names. Business schema is checked on the Task/native boundary.
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    std::vector<std::string> bag;for(size_t row=0;row<result->RowCount();++row){std::string value;for(size_t col=0;col<result->ColumnCount();++col){if(col)value+='|';auto v=result->Collection().GetValue(col,row);value+=v.IsNull()?"NULL":v.ToString();}bag.push_back(std::move(value));}
    if(!ordered)std::sort(bag.begin(),bag.end());return bag;
}
void native_equivalence(Fixture &f) {
    auto sort=planning_node<c::Sort>(c::SortOrder::Ordering{planning_node<c::SortOrder>(f.b,c::SortDirection::ascending())},false,f.leaf);
    auto expand=planning_node<c::Expand>(c::Expand::Projections{{f.a,f.b},{f.a,f.c}},Attrs{f.a,f.b},f.leaf);
    Rows rows{{1,4,9},{2,1,8},{d::Value(d::LogicalType::INTEGER),3,7},{1,4,9}};
    auto alias=planning_node<c::Alias>(planning_node<c::Coalesce>(c::Expression::Children{f.a,planning_node<c::Literal>(d::Value::INTEGER(10))}),"old");
    auto renamed=project({alias->to_attribute()->with_name("NEW")},project({alias},f.leaf));
    for(const auto &original:std::vector<Plan>{project({f.a},sort),project({f.a},expand),renamed}) {
        auto optimized=planning_node<Batches>()->execute(original);check(!optimized->fast_equals(*original),"native fixture must actually prune");
        std::vector<std::string> before_names,after_names;
        auto before=execute_task(f,original,rows,true,&before_names),after=execute_task(f,optimized,rows,true,&after_names);
        check(before==after&&before_names==after_names,"source batch changed complete native Task values, NULL, duplicate counts, order or schema names");
        if(original==renamed)check(after_names==std::vector<std::string>{"NEW"},"SPARK-36353 preserved schema name reaches sealed native Task output");
        std::vector<std::string> expected=original==renamed ? std::vector<std::string>{"1","2","10","1"} :
            original->children()[0]==expand ? std::vector<std::string>{"1","2","NULL","1","1","2","NULL","1"} :
            std::vector<std::string>{"2","NULL","1","1"};
        auto before_bag=before,after_bag=after;
        std::sort(expected.begin(),expected.end());std::sort(before_bag.begin(),before_bag.end());std::sort(after_bag.begin(),after_bag.end());
        check(before_bag==expected && after_bag==expected,"column pruning changed fixed values or multiplicities");
        check(planning_node<Batches>()->execute(optimized)->fast_equals(*optimized),"source four-rule FixedPoint batch is stable");
    }
}
} // namespace

TEST(CatalystColumnPruning, MergeMetadata) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        merge_metadata(f);
    });
}

TEST(CatalystColumnPruning, BasicPruning) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        basic_pruning(f);
    });
}

TEST(CatalystColumnPruning, JoinSetWindowCte) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        join_set_window_cte(f);
    });
}

TEST(CatalystColumnPruning, GeneratorAndCleanup) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        generator_and_cleanup(f);
    });
}

TEST(CatalystColumnPruning, NestedHandoff) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        nested_handoff(f);
    });
}

TEST(CatalystColumnPruning, NativeEquivalence) {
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
