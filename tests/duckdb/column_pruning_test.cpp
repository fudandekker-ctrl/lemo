#include "cspark/catalyst/optimizer/column_pruning.hpp"
#include "cspark/catalyst/optimizer/collapse_project.hpp"
#include "cspark/catalyst/optimizer/remove_noop_operators.hpp"
#include "cspark/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "cspark/catalyst/plans/logical/merge_rows.hpp"
#include "cspark/catalyst/plans/logical/attach_distributed_sequence.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/object.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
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
using Plan=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool v,const char *m){if(!v)throw std::runtime_error(m);}
template<class F>void rejects(F f,const char *text){try{f();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected pruning contract rejection");}
auto attr(const char *name,d::LogicalType type=d::LogicalType::INTEGER){return std::make_shared<c::AttributeReference>(name,std::move(type));}
auto project(c::Project::ProjectList fields,Plan child){return std::make_shared<c::Project>(std::move(fields),std::move(child));}
struct Fixture{d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};std::shared_ptr<c::AttributeReference>a=attr("a"),b=attr("b"),c=attr("c");std::shared_ptr<c::LocalRelation>leaf=std::make_shared<c::LocalRelation>(Attrs{a,b,c});};
void merge_metadata(Fixture &f) {
    auto truth=c::Literal::true_literal();auto keep=std::make_shared<c::MergeRows::Keep>(truth,c::Expression::Children{f.a,f.b});
    auto discard=std::make_shared<c::MergeRows::Discard>(truth);auto split=std::make_shared<c::MergeRows::Split>(truth,c::Expression::Children{f.a},c::Expression::Children{f.b,f.c});
    check(keep->children().size()==3&&keep->outputs().size()==1&&discard->outputs().empty()&&split->outputs().size()==2,"source instruction children and output groups");
    for(const Expr &i:std::vector<Expr>{keep,discard,split}){check(!i->nullable()&&!i->foldable()&&i->data_type()==d::LogicalType::SQLNULL&&dynamic_cast<const c::detail::UnevaluableMarker *>(i.get()),"instruction is real Unevaluable metadata, not executable value kernel");auto clone=i->clone();check(clone->fast_equals(*i)&&clone->hash_code()==i->hash_code(),"instruction structural clone");}
    auto boundary=std::make_shared<c::MergeRows::Split>(truth,c::Expression::Children{f.a,f.b},c::Expression::Children{f.c});
    check(!split->fast_equals(*boundary),"same flat children with different Split boundaries are distinct");
    auto copied=std::dynamic_pointer_cast<const c::MergeRows::Split>(split->with_new_children({truth,f.c,f.a,f.b}));
    check(copied->output().size()==1&&copied->output()[0]==f.c&&copied->other_output()==c::Expression::Children{f.a,f.b},"Split copy retains group boundaries");
    auto source=attr("source",d::LogicalType::BOOLEAN),target=attr("target",d::LogicalType::BOOLEAN),row1=attr("__ROW_ID",d::LogicalType::BIGINT),row2=attr("__row_id",d::LogicalType::BIGINT),produced=attr("new_output");
    auto leaf=std::make_shared<c::LocalRelation>(Attrs{source,target,f.a,f.b,f.c,row1,row2});
    auto operation=std::make_shared<c::MergeRows>(source,target,c::MergeRows::Instructions{keep},c::MergeRows::Instructions{discard},c::MergeRows::Instructions{split},true,Attrs{f.a,produced},leaf);
    check(operation->instructions().size()==3&&operation->instructions()[0]==keep&&operation->instructions()[1]==discard&&operation->outputs().size()==3,"MergeRows preserves three instruction sequences and flattened output groups");
    auto refs=operation->references();check(refs.contains(*row1)&&!refs.contains(*row2)&&refs.contains(*source)&&refs.contains(*target)&&!refs.contains(*produced)&&operation->produced_attributes()==c::AttributeSet(produced),"ROW_ID uses first resolver match, and produced fields are excluded from input references");
    auto clone=operation->clone();check(clone->fast_equals(*operation)&&clone->hash_code()==operation->hash_code(),"MergeRows clone retains all groups, output and options");
    auto missing=std::dynamic_pointer_cast<const c::MergeRows>(operation->with_new_children({f.leaf}));rejects([&]{missing->references();},"Cannot find row ID attr");
    auto unchecked=std::make_shared<c::MergeRows>(truth,truth,c::MergeRows::Instructions{},c::MergeRows::Instructions{},c::MergeRows::Instructions{},false,Attrs{f.a},f.leaf);
    check(unchecked->references()==c::AttributeSet(f.a),"cardinality disabled does not request row ID");
    c::MergeRows::Options sensitive;sensitive.case_sensitive=true;
    auto exact=std::make_shared<c::MergeRows>(truth,truth,c::MergeRows::Instructions{},c::MergeRows::Instructions{},c::MergeRows::Instructions{},true,Attrs{},leaf,sensitive);
    check(exact->references().contains(*row2)&&!exact->references().contains(*row1),"case-sensitive query snapshot changes resolver match without hardcoded case fold");
    auto small=std::make_shared<c::MergeRows>(truth,truth,c::MergeRows::Instructions{std::make_shared<c::MergeRows::Keep>(truth,c::Expression::Children{f.a})},c::MergeRows::Instructions{},c::MergeRows::Instructions{},true,Attrs{produced},leaf);
    auto pruned=std::dynamic_pointer_cast<const c::MergeRows>(c::ColumnPruning().apply(small));
    check(pruned->child()->output_set()==c::AttributeSet(f.a).added(row1)&&pruned->references().contains(*row1),"real ColumnPruning keeps implicit cardinality row ID and drops unused columns");
    rejects([&]{operation->map_expressions([&](const Expr &expression)->Expr{return expression==keep?truth:expression;});},"requires Instruction");
}
void basic_pruning(Fixture &f) {
    c::ColumnPruning rule;
    auto lower=project({f.a,f.b,f.c},f.leaf);auto result=std::dynamic_pointer_cast<const c::Project>(rule.apply(project({f.a},lower)));
    check(std::dynamic_pointer_cast<const c::Project>(result->child())->project_list().size()==1,"nested Project output list is pruned without changing upper identity");
    auto key=std::make_shared<c::Alias>(f.a,"key"),extra=std::make_shared<c::Alias>(f.b,"extra");
    auto aggregate=std::make_shared<c::Aggregate>(c::Expression::Children{f.a,f.b},c::Aggregate::AggregateList{key,extra},f.leaf);
    auto aggregate_top=std::dynamic_pointer_cast<const c::Project>(rule.apply(project({key->to_attribute()},aggregate)));auto agg=std::dynamic_pointer_cast<const c::Aggregate>(aggregate_top->child());
    check(agg->aggregate_expressions().size()==1&&agg->grouping_expressions().size()==2&&agg->child()->output_set()==c::AttributeSet(f.a).added(f.b),"Aggregate output prunes separately from grouping keys and needed child inputs");
    auto expand=std::make_shared<c::Expand>(c::Expand::Projections{{f.a,f.b},{f.a,f.c}},Attrs{f.a,f.b},f.leaf);
    auto expanded=std::dynamic_pointer_cast<const c::Expand>(std::dynamic_pointer_cast<const c::Project>(rule.apply(project({f.a},expand)))->child());
    check(expanded->output().size()==1&&expanded->projections().size()==2&&expanded->projections()[0].size()==1&&expanded->projections()[1].size()==1&&expanded->child()->output_set()==c::AttributeSet(f.a),"Expand prunes output and every projection in the same positions");
    auto sequence=attr("seq",d::LogicalType::BIGINT);auto attached=std::make_shared<c::AttachDistributedSequence>(sequence,f.leaf);
    check(attached->output()[0]==sequence&&attached->produced_attributes()==c::AttributeSet(sequence)&&attached->references().empty(),"sequence metadata field is generated, not an input reference");
    check(attached->clone()->fast_equals(*attached),"sequence metadata clone");
    auto dropped=rule.apply(project({f.a},attached));check(!dropped->exists([](const Plan &p){return dynamic_cast<const c::AttachDistributedSequence *>(p.get())!=nullptr;}),"unreferenced sequence node is dropped using its actual type");
    auto kept=std::dynamic_pointer_cast<const c::Project>(rule.apply(project({sequence},attached)));auto seq=std::dynamic_pointer_cast<const c::AttachDistributedSequence>(kept->child());
    check(seq&&seq->child()->output().empty(),"used sequence remains while unrelated input columns prune");
    auto object=attr("object");auto deserialize=std::make_shared<c::DeserializeToObject>(f.a,object,f.leaf);
    auto deserialized=std::dynamic_pointer_cast<const c::DeserializeToObject>(rule.apply(deserialize));check(deserialized->child()->output_set()==c::AttributeSet(f.a),"DeserializeToObject inputs follow deserializer references");
}
void join_set_window_cte(Fixture &f) {
    c::ColumnPruning rule;auto x=attr("x"),y=attr("y"),z=attr("z");auto right=std::make_shared<c::LocalRelation>(Attrs{x,y,z});
    for(Plan child:std::vector<Plan>{std::make_shared<c::Except>(f.leaf,right,true),std::make_shared<c::Intersect>(f.leaf,right,false),std::make_shared<c::Distinct>(f.leaf)}) {
        auto original=project({f.a},child);check(rule.apply(original)==original,"SetOperation/Distinct matched no-op blocks generic input pruning");
    }
    auto union_plan=std::make_shared<c::Union>(f.leaf,right);auto u=std::dynamic_pointer_cast<const c::Union>(std::dynamic_pointer_cast<const c::Project>(rule.apply(project({union_plan->output()[1]},union_plan)))->child());
    check(u->children()[0]->output()[0]->expr_id()==f.b->expr_id()&&u->children()[1]->output()[0]->expr_id()==y->expr_id()&&u->children()[1]->output().size()==1,"Union uses first child structural positions, not other-branch ExprIds");
    auto equality=f.compiler.bind_comparison(std::make_shared<c::EqualTo>(f.a,x));
    auto semi=std::make_shared<c::Join>(f.leaf,right,std::make_shared<c::LeftSemi>(),equality,c::JoinHint::NONE);auto optimized=std::dynamic_pointer_cast<const c::Join>(rule.apply(semi));
    check(optimized->left()==f.leaf&&optimized->right()->output_set()==c::AttributeSet(x),"LeftExistence prunes only right input using join references");
    auto inner=std::make_shared<c::Join>(f.leaf,right,std::make_shared<c::Inner>(),equality,c::JoinHint::NONE);
    auto inner_top=std::dynamic_pointer_cast<const c::Project>(rule.apply(project({f.b},inner)));auto join=std::dynamic_pointer_cast<const c::Join>(inner_top->child());
    check(join->left()->output_set()==c::AttributeSet(f.a).added(f.b)&&join->right()->output_set()==c::AttributeSet(x),"generic Project Join keeps condition keys on both sides");
    // Window fields here are planning metadata, not executable window kernels.
    auto w1=std::make_shared<c::Alias>(f.b,"w1"),w2=std::make_shared<c::Alias>(f.c,"w2");auto window=std::make_shared<c::Window>(c::Window::WindowExpressions{w1,w2},c::Expression::Children{f.a},c::SortOrder::Ordering{},f.leaf);
    auto window_top=std::dynamic_pointer_cast<const c::Project>(rule.apply(project({w1->to_attribute()},window)));auto w=std::dynamic_pointer_cast<const c::Window>(window_top->child());check(w&&w->window_expressions().size()==1&&w->window_expressions()[0]==w1,"unused window fields prune without changing selected field identity");
    auto removed=std::dynamic_pointer_cast<const c::Project>(rule.apply(project({f.a},window)));check(!dynamic_cast<const c::Window *>(removed->child().get()),"empty window expression list removes Window");
    auto def=std::make_shared<c::CTERelationDef>(right,400);auto cte=std::make_shared<c::WithCTE>(f.leaf,c::WithCTE::Definitions{def});
    auto cte_top=std::dynamic_pointer_cast<const c::Project>(rule.apply(project({f.b},cte)));auto with=std::dynamic_pointer_cast<const c::WithCTE>(cte_top->child());
    check(with->cte_defs()[0]==def&&with->plan()->output_set()==c::AttributeSet(f.b)&&def->output().size()==3,"WithCTE pruning is confined to main plan, not definitions");
}
void generator_and_cleanup(Fixture &f) {
    c::ColumnPruning rule;auto array=attr("array",d::LogicalType::LIST(d::LogicalType::INTEGER));auto unused=attr("unused");auto leaf=std::make_shared<c::LocalRelation>(Attrs{array,unused});auto explode=std::make_shared<c::Explode>(array);
    auto generated=c::LocalRelation::from_schema(c::PlanSchema{explode->element_schema_annotations()->fields()})->output();
    auto generate=std::make_shared<c::Generate>(explode,std::vector<int32_t>{},false,std::nullopt,generated,leaf);
    auto p=std::dynamic_pointer_cast<const c::Project>(rule.apply(project({generated[0]},generate)));auto g=std::dynamic_pointer_cast<const c::Generate>(p->child());
    check(g->child()->output_set()==c::AttributeSet(array)&&g->unrequired_child_index()==std::vector<int32_t>{0}&&g->required_child_output().empty(),"Generate recomputes unrequired indices after child pruning");
    auto keep_input=std::dynamic_pointer_cast<const c::Project>(rule.apply(project({array,generated[0]},generate)));auto keep=std::dynamic_pointer_cast<const c::Generate>(keep_input->child());check(keep->unrequired_child_index().empty()&&keep->required_child_output()==Attrs{array},"explicitly projected generator input remains required");
    auto lower=project({f.a},f.leaf);auto condition=c::Literal::true_literal();auto base=project({f.a},std::make_shared<c::Filter>(condition,lower));
    auto cleaned=std::dynamic_pointer_cast<const c::Project>(rule.apply(base));check(std::dynamic_pointer_cast<const c::Filter>(cleaned->child())->child()==f.leaf,"cleanup removes attribute-only Project beneath Filter");
    auto conflict=project({f.a},std::make_shared<c::Filter>(std::make_shared<c::Exists>(std::make_shared<c::LocalRelation>(Attrs{f.b})),lower));
    auto protected_plan=std::dynamic_pointer_cast<const c::Project>(rule.apply(conflict));check(dynamic_cast<const c::Project *>(std::dynamic_pointer_cast<const c::Filter>(protected_plan->child())->child().get()),"subquery output conflict protects inner projection");
    auto alias=std::make_shared<c::Alias>(f.a,"rename",f.a->expr_id());auto alias_lower=project({alias},f.leaf);auto alias_plan=project({alias->to_attribute()},std::make_shared<c::Filter>(condition,alias_lower));
    auto alias_kept=std::dynamic_pointer_cast<const c::Project>(rule.apply(alias_plan));check(dynamic_cast<const c::Project *>(std::dynamic_pointer_cast<const c::Filter>(alias_kept->child())->child().get()),"cleanup requires AttributeReference, not alias even with same ExprId");
}
class Batches final:public c::RuleExecutor<c::LogicalPlan> {
protected:
    std::string name()const override{return "ColumnPruningSourceSuiteBatchFixture";}
    std::vector<Batch> batches()const override{return {{"ColumnPruning",fixed_point(100),{std::make_shared<c::PushPredicateThroughNonJoin>(),std::make_shared<c::ColumnPruning>(),std::make_shared<c::RemoveNoopOperators>(),std::make_shared<c::CollapseProject>()}}};}
};
void nested_handoff(Fixture &f) {
    const auto type=d::LogicalType::STRUCT({{"keep",d::LogicalType::INTEGER},{"unused",d::LogicalType::INTEGER}});auto root=attr("root",type);
    auto leaf=std::make_shared<c::LocalRelation>(Attrs{root,f.b});auto field=std::make_shared<c::GetStructField>(root,0);
    auto build=[&]{return project({std::make_shared<c::Alias>(field,"selected")},std::make_shared<c::Sort>(c::SortOrder::Ordering{std::make_shared<c::SortOrder>(f.b,c::SortDirection::ascending())},false,leaf));};
    auto result=std::dynamic_pointer_cast<const c::Project>(Batches().execute(build()));auto sort=std::dynamic_pointer_cast<const c::Sort>(result->child());auto projection=std::dynamic_pointer_cast<const c::Project>(sort->child());
    check(projection&&projection->project_list()[0]->name()=="_extract_keep"&&result->project_list()[0]->references().subset_of(projection->output_set()),"ColumnPruning actually consumes ordinary nested helper before generic fallback");
    c::NestedColumnAliasingOptions options;options.nested_schema_pruning_enabled=false;
    auto conservative=std::dynamic_pointer_cast<const c::Project>(c::ColumnPruning(options).apply(build()));auto unchanged_sort=std::dynamic_pointer_cast<const c::Sort>(conservative->child());
    check(unchanged_sort->child()->output_set().contains(*root),"nested schema optimization off retains whole native struct without invalid plan");
    auto array=attr("nested_array",d::LogicalType::LIST(type));auto generator=std::make_shared<c::Explode>(array);auto out=c::LocalRelation::from_schema(c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
    auto generate=std::make_shared<c::Generate>(generator,std::vector<int32_t>{0},false,std::nullopt,out,std::make_shared<c::LocalRelation>(Attrs{array}));
    auto top=project({std::make_shared<c::Alias>(std::make_shared<c::GetStructField>(out[0],0),"selected")},generate);
    auto pruned=std::dynamic_pointer_cast<const c::Project>(Batches().execute(top));auto g=std::dynamic_pointer_cast<const c::Generate>(pruned->child());
    check(pruned->resolved()&&g->generator_output()[0]->data_type()==d::LogicalType::INTEGER,"ColumnPruning reaches GeneratorNestedColumnAliasing and closes type replacement in real batches");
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

std::vector<std::string> execute_task(Fixture &f,const Plan &logical,const Rows &rows,bool ordered=false,std::vector<std::string> *names=nullptr) {
    auto physical_input=std::make_shared<Input>(f.leaf->output());auto inputs=std::make_shared<Inputs>();inputs->bindings={{f.leaf,physical_input}};
    auto planner=std::make_shared<Planner>();planner->configured={inputs,std::make_shared<e::BasicOperators>()};
    auto prepared=e::exchange::EnsureRequirements().apply(planner->plan(logical).next());
    uint64_t next=1000;int builds=0;cspark::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};
    cspark::NativeTaskInputBinding input{physical_input,[&](d::Connection &,const auto &allocate){++builds;return native_values(f.leaf->output(),rows,allocate);}};
    auto native=cspark::compile_native_task_region(f.connection,prepared,{input},options);native->ResolveOperatorTypes();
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
    auto sort=std::make_shared<c::Sort>(c::SortOrder::Ordering{std::make_shared<c::SortOrder>(f.b,c::SortDirection::ascending())},false,f.leaf);
    auto expand=std::make_shared<c::Expand>(c::Expand::Projections{{f.a,f.b},{f.a,f.c}},Attrs{f.a,f.b},f.leaf);
    Rows rows{{1,4,9},{2,1,8},{d::Value(d::LogicalType::INTEGER),3,7},{1,4,9}};
    auto alias=std::make_shared<c::Alias>(std::make_shared<c::Coalesce>(c::Expression::Children{f.a,std::make_shared<c::Literal>(d::Value::INTEGER(10))}),"old");
    auto renamed=project({alias->to_attribute()->with_name("NEW")},project({alias},f.leaf));
    for(const auto &original:std::vector<Plan>{project({f.a},sort),project({f.a},expand),renamed}) {
        auto optimized=Batches().execute(original);check(!optimized->fast_equals(*original),"native fixture must actually prune");
        std::vector<std::string> before_names,after_names;
        auto before=execute_task(f,original,rows,true,&before_names),after=execute_task(f,optimized,rows,true,&after_names);
        check(before==after&&before_names==after_names,"source batch changed complete native Task values, NULL, duplicate counts, order or schema names");
        if(original==renamed)check(after_names==std::vector<std::string>{"NEW"},"SPARK-36353 preserved schema name reaches sealed native Task output");
        check(Batches().execute(optimized)->fast_equals(*optimized),"source four-rule FixedPoint batch is stable");
    }
}
} // namespace
int main(){try{Fixture f;merge_metadata(f);basic_pruning(f);join_set_window_cte(f);generator_and_cleanup(f);nested_handoff(f);native_equivalence(f);std::cout<<"MergeRows/sequence metadata and ColumnPruning contracts/native Task equivalence passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
