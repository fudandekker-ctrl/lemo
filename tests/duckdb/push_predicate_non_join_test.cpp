#include "cspark/catalyst/optimizer/push_down_predicates.hpp"
#include "cspark/catalyst/optimizer/reorder_join.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/script_transformation.hpp"
#include "cspark/catalyst/plans/logical/object.hpp"
#include "cspark/catalyst/plans/logical/pivot.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_callable.hpp"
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
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *message){try{f();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected non-join failure");}
auto attr(const char *name,d::LogicalType type=d::LogicalType::INTEGER){return std::make_shared<c::AttributeReference>(name,std::move(type));}
auto filter(Expr condition,Plan child){return std::make_shared<c::Filter>(condition,child);}
auto project(c::Project::ProjectList fields,Plan child){return std::make_shared<c::Project>(std::move(fields),child);}
Expr all(c::Expression::Children expressions){check(!expressions.empty(),"nonempty fixture conjunction");auto result=expressions.front();for(size_t i=1;i<expressions.size();++i)result=std::make_shared<c::And>(result,expressions[i]);return result;}
class Facts final:public c::UnaryExpression{
public:
    Facts(Expr child,bool stable=true,bool can_throw=false):UnaryExpression(std::move(child)),stable_(stable),can_throw_(can_throw){}
    bool deterministic()const override{return stable_;}bool throwable()const override{return can_throw_;}
    d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    std::string node_name()const override{return "NonJoinFactsFixture";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Ptr copy_with_children(Children children)const override{return std::make_shared<Facts>(children.at(0),stable_,can_throw_);}
    bool same_parameters(const c::Expression &other)const override{const auto &p=static_cast<const Facts&>(other);return stable_==p.stable_&&can_throw_==p.can_throw_;}
    size_t parameter_hash()const override{return stable_+2*can_throw_;}
private:const bool stable_,can_throw_;
};
struct Fixture{
    d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    std::shared_ptr<c::AttributeReference> a=attr("a"),b=attr("b");std::shared_ptr<c::LocalRelation> leaf=std::make_shared<c::LocalRelation>(Attrs{a,b});
    Expr gt(Expr value,int number=0){auto literal=std::make_shared<c::Literal>(value->data_type()==d::LogicalType::BIGINT?d::Value::BIGINT(number):d::Value::INTEGER(number));return compiler.bind_comparison(std::make_shared<c::GreaterThan>(value,literal));}
};
void project_and_aggregate(Fixture &f){
    c::PushPredicateThroughNonJoin rule;
    auto x=std::make_shared<c::Alias>(f.a,"x");auto p=project({x,f.b},f.leaf);auto condition=f.gt(x->to_attribute());
    auto result=rule.apply_locally(filter(condition,p));
    check(result&&(*result)->fast_equals(*project({x,f.b},filter(f.gt(f.a),f.leaf))),"source Project alias replacement");
    auto unstable=std::make_shared<Facts>(condition,false);
    auto moved=rule.apply_locally(filter(unstable,p));
    auto moved_project=std::dynamic_pointer_cast<const c::Project>(*moved);auto moved_filter=std::dynamic_pointer_cast<const c::Filter>(moved_project->child());
    check(moved_filter&&!moved_filter->condition()->deterministic()&&moved_filter->condition()->references()==c::AttributeSet(f.a),"non-deterministic predicate may cross deterministic Project and is remapped");
    auto v=std::make_shared<c::Alias>(std::make_shared<Facts>(f.gt(f.b),false),"unused_volatile");
    auto bad_project=project({f.a,v},f.leaf);
    check(!rule.apply_locally(filter(f.gt(f.a),bad_project)),"unused non-deterministic Project field still blocks pushdown");
    auto conflict=std::make_shared<c::Exists>(f.leaf);
    check(!rule.apply_locally(filter(conflict,p)),"subquery output attribute overlap blocks Project pushdown");
    auto private_attr=attr("private");auto no_overlap=std::make_shared<c::Exists>(std::make_shared<c::LocalRelation>(Attrs{private_attr}));
    check(rule.apply_locally(filter(no_overlap,p)).has_value(),"disjoint subquery output is allowed");
    auto inside=project({std::make_shared<c::Alias>(std::make_shared<c::Literal>(d::Value::INTEGER(1)),"hidden")},f.leaf);
    check(rule.apply_locally(filter(std::make_shared<c::Exists>(inside),p)).has_value(),"conflict test uses only subquery output, without recursively treating hidden inner-plan columns as outer references");
    auto key=std::make_shared<c::Alias>(f.a,"key"),count=std::make_shared<c::Alias>(cspark::bind_native_count(f.connection,f.b)->to_aggregate_expression(),"n");
    auto agg=std::make_shared<c::Aggregate>(c::Expression::Children{f.a},c::Aggregate::AggregateList{key,count},f.leaf);
    auto key_pred=f.gt(key->to_attribute()),count_pred=f.gt(count->to_attribute());
    auto pushed=rule.apply_locally(filter(all({count_pred,key_pred}),agg));
    auto expected=filter(count_pred,std::make_shared<c::Aggregate>(agg->grouping_expressions(),agg->aggregate_expressions(),filter(f.gt(f.a),f.leaf),agg->hint()));
    check(pushed&&(*pushed)->fast_equals(*expected),"Aggregate grouping alias pushes while actual aggregate result stays above");
    auto constant=std::make_shared<c::Alias>(std::make_shared<c::Literal>(d::Value::INTEGER(1)),"constant");
    auto with_constant=std::make_shared<c::Aggregate>(c::Expression::Children{f.a},c::Aggregate::AggregateList{key,count,constant},f.leaf);
    check(dynamic_cast<const c::Aggregate *>(rule.apply_locally(filter(f.gt(constant->to_attribute()),with_constant))->get()),"an alias-to-constant has nonempty original references and may push");
    auto bare=filter(c::Literal::false_literal(),with_constant);auto unchanged=rule.apply_locally(bare);
    check(unchanged&&*unchanged==bare,"bare constant does not push through grouped Aggregate; matched no-op is preserved");
    auto global=std::make_shared<c::Aggregate>(c::Expression::Children{},c::Aggregate::AggregateList{count},f.leaf);
    check(!rule.apply_locally(filter(c::Literal::false_literal(),global)),"global Aggregate is not eligible");
    auto text=attr("text",d::LogicalType::VARCHAR);auto text_leaf=std::make_shared<c::LocalRelation>(Attrs{text});auto text_alias=std::make_shared<c::Alias>(text,"text_key");
    auto text_agg=std::make_shared<c::Aggregate>(c::Expression::Children{text},c::Aggregate::AggregateList{text_alias},text_leaf);
    auto cast=f.compiler.bind_cast(std::make_shared<c::Cast>(text_alias->to_attribute(),d::LogicalType::INTEGER));auto throwable=f.gt(cast);
    check(throwable->deterministic()&&throwable->throwable(),"real cast is deterministic and throwable");
    auto throwable_result=rule.apply_locally(filter(throwable,text_agg));
    check(throwable_result&&dynamic_cast<const c::Aggregate *>((*throwable_result).get()),"Aggregate explicitly permits throwable grouping-key predicate");
}
void window_and_union(Fixture &f){
    c::PushPredicateThroughNonJoin rule;
    auto output=std::make_shared<c::Alias>(f.b,"window_value");
    // Metadata fields only; this named fixture does not claim an executable window kernel.
    auto window=std::make_shared<c::Window>(c::Window::WindowExpressions{output},c::Expression::Children{f.a},c::SortOrder::Ordering{},f.leaf);
    auto part=f.gt(f.a),rest=f.gt(output->to_attribute());auto nd=std::make_shared<Facts>(f.gt(f.a),false);
    auto original=filter(all({nd,part,rest}),window);auto pushed=rule.apply_locally(original);
    auto expected=filter(all({rest,nd}),window->with_new_children({filter(part,f.leaf)}));
    check(pushed&&(*pushed)->fast_equals(*expected),"Window partitions all deterministic terms, including after nondeterministic term, and restores rest++nondeterministic order");
    auto compound=std::make_shared<c::Coalesce>(c::Expression::Children{f.a,std::make_shared<c::Literal>(d::Value::INTEGER(0))});
    auto bad_window=std::make_shared<c::Window>(c::Window::WindowExpressions{output},c::Expression::Children{compound},c::SortOrder::Ordering{},f.leaf);
    check(!rule.apply_locally(filter(part,bad_window)),"compound partition expression is not an AttributeReference source guard");
    auto x=attr("x"),y=attr("y");auto right=std::make_shared<c::LocalRelation>(Attrs{x,y});auto u=std::make_shared<c::Union>(f.leaf,right);
    auto filtered=rule.apply_locally(filter(all({nd,part}),u));
    auto expected_union=std::make_shared<c::Union>(filter(part,f.leaf),filter(f.gt(x),right));
    check(filtered&&(*filtered)->fast_equals(*filter(nd,expected_union)),"Union remaps deterministic predicate positions and retains nondeterminism above");
    auto duplicate=std::make_shared<c::LocalRelation>(Attrs{f.a,f.a});auto dup_union=std::make_shared<c::Union>(duplicate,right);
    auto dup=std::dynamic_pointer_cast<const c::Union>(*rule.apply_locally(filter(part,dup_union)));
    check(std::dynamic_pointer_cast<const c::Filter>(dup->children()[1])->condition()->references()==c::AttributeSet(x),"first duplicate ExprId position wins instead of last-wins map");
    auto external=attr("outside");rejects([&]{rule.apply_locally(filter(f.gt(external),u));},"references escaped child");
    auto none=filter(nd,u);check(*rule.apply_locally(none)==none,"Union nondeterministic-only local match is unchanged");
}

// Planning-only Generator metadata; no row kernel is supplied by this fixture.
class GeneratorMetadata final:public c::Generator {
public:
    explicit GeneratorMetadata(Expr input):children_{std::move(input)}{}
    const Children &children()const override{return children_;}
    d::LogicalType element_schema()const override{return d::LogicalType::STRUCT({{"value",d::LogicalType::INTEGER}});}
    std::string node_name()const override{return "GeneratorMetadataFixture";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Ptr copy_with_children(Children children)const override{return std::make_shared<GeneratorMetadata>(children.at(0));}
    bool same_parameters(const c::Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
private:const Children children_;
};
void generic_unary(Fixture &f) {
    c::PushPredicateThroughNonJoin rule;
    auto generated=attr("generated");
    auto expand=std::make_shared<c::Expand>(c::Expand::Projections{{f.a,f.b},{f.a,std::make_shared<c::Literal>(d::Value::INTEGER(1))}},Attrs{f.a,generated},f.leaf);
    auto order=std::make_shared<c::SortOrder>(f.a,c::SortDirection::ascending(),c::NullOrdering::nulls_first());
    auto callable=cspark::bind_native_callable(f.connection,"main","setseed",c::AnnotatedType(d::LogicalType::DOUBLE));
    auto append=std::make_shared<c::AppendColumns>(callable,d::LogicalType::DOUBLE,f.leaf->schema(),f.a,c::AppendColumns::Serializer{},f.leaf);
    check(!append->deterministic(),"opaque native callable makes node nondeterministic but is not an ordinary expression");
    auto generator=std::make_shared<c::Generate>(std::make_shared<GeneratorMetadata>(f.b),std::vector<int32_t>{},false,std::nullopt,Attrs{generated},f.leaf);
    auto pivot=std::make_shared<c::Pivot>(c::Pivot::NamedList{f.a},f.b,c::Expression::Children{std::make_shared<c::Literal>(d::Value::INTEGER(1))},c::Expression::Children{f.b},f.leaf);
    std::vector<Plan> nodes{append,generator,pivot,
        std::make_shared<c::Distinct>(f.leaf),
        std::make_shared<c::Repartition>(3,true,f.leaf),
        std::make_shared<c::RepartitionByExpression>(c::Expression::Children{f.a},f.leaf,3),
        std::make_shared<c::RebalancePartitions>(c::Expression::Children{f.a},f.leaf),
        std::make_shared<c::ScriptTransformation>("metadata-only",Attrs{generated},f.leaf,c::ScriptInputOutputSchema{}),
        std::make_shared<c::Sort>(c::SortOrder::Ordering{order},false,f.leaf),expand};
    auto push=f.gt(f.a),rest=f.gt(generated);auto nd=std::make_shared<Facts>(push,false);
    for(const auto &node:nodes) {
        auto unary=std::dynamic_pointer_cast<const c::UnaryNode>(node);
        check(c::PushPredicateThroughNonJoin::can_push_through(*unary),"source unary whitelist");
        auto result=rule.apply_locally(filter(all({nd,push,rest}),node));
        auto expected=filter(all({rest,nd}),node->with_new_children({filter(push,f.leaf)}));
        check(result&&(*result)->fast_equals(*expected),"generic input-reference pushdown and residual order");
        auto unchanged=filter(nd,node);check(*rule.apply_locally(unchanged)==unchanged,"matched generic no-op preserves identity");
    }
    auto volatile_expand=std::make_shared<c::Expand>(c::Expand::Projections{{f.a,nd}},Attrs{f.a,generated},f.leaf);
    check(!rule.apply_locally(filter(push,volatile_expand)),"unused nondeterministic unary expression blocks pushdown");
    auto limit=std::make_shared<c::LocalLimit>(std::make_shared<c::Literal>(d::Value::INTEGER(2)),f.leaf);
    check(!rule.apply_locally(filter(push,limit)),"Limit remains outside source whitelist");
}
class OnePass final:public c::RuleExecutor<c::LogicalPlan> {
protected:
    std::string name()const override{return "FilterPushdownOnePassFixture";}
    std::vector<Batch> batches()const override{return {{"OnePass",once,{std::make_shared<c::ReorderJoin>(),std::make_shared<c::PushDownPredicates>()}}};}
};
void composition(Fixture &f) {
    auto x=std::make_shared<c::Alias>(f.a,"x");auto y=std::make_shared<c::Alias>(x->to_attribute(),"y");
    auto inner=project({x,f.b},f.leaf);auto outer=project({y,f.b},inner);
    auto original=filter(f.gt(y->to_attribute()),outer);
    auto expected=project({y,f.b},project({x,f.b},filter(f.gt(f.a),f.leaf)));
    auto result=OnePass().execute(original);
    if(!result->fast_equals(*expected))throw std::runtime_error("one source Once pass differs\nActual:\n"+result->tree_string()+"Expected:\n"+expected->tree_string());
    // CombineFilters wins orElse at this node; the rewritten root is not revisited.
    auto with_middle=filter(f.gt(y->to_attribute()),project({y,f.b},filter(f.gt(f.b),inner)));
    auto once_expected=project({y,f.b},filter(all({f.gt(f.b),f.gt(x->to_attribute())}),inner));
    check(OnePass().execute(with_middle)->fast_equals(*once_expected),"source orElse and down traversal do not reapply NonJoin at the combined Filter root");
    auto right_attr=attr("right");auto right=std::make_shared<c::LocalRelation>(Attrs{right_attr});
    auto join=std::make_shared<c::Join>(f.leaf,right,std::make_shared<c::Inner>(),c::Literal::true_literal(),c::JoinHint::NONE);
    auto wrapped=project({x,f.b,right_attr},join);
    auto optimized=c::PushDownPredicates().apply(filter(f.gt(x->to_attribute()),wrapped));
    auto expected_join=std::make_shared<c::Join>(filter(f.gt(f.a),f.leaf),right,std::make_shared<c::Inner>(),c::Literal::true_literal(),c::JoinHint::NONE);
    check(optimized->fast_equals(*project({x,f.b,right_attr},expected_join)),"composite enters Join branch after Project rewrite");
}
using Rows=std::vector<std::vector<d::Value>>;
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
    d::Value null(d::LogicalType::INTEGER);Rows rows{{-1,4},{0,5},{1,7},{1,7},{2,null},{null,8}};
    auto alias=std::make_shared<c::Alias>(f.a,"alias");auto inner=project({alias,f.b},f.leaf);
    auto alias2=std::make_shared<c::Alias>(alias->to_attribute(),"alias2");auto outer=project({alias2,f.b},inner);
    auto generated=attr("generated");auto expand=std::make_shared<c::Expand>(c::Expand::Projections{{f.a,f.b},{f.a,std::make_shared<c::Literal>(d::Value::INTEGER(1))}},Attrs{f.a,generated},f.leaf);
    auto order=std::make_shared<c::SortOrder>(f.a,c::SortDirection::ascending(),c::NullOrdering::nulls_first());
    auto sort=std::make_shared<c::Sort>(c::SortOrder::Ordering{order},false,f.leaf);
    std::vector<Plan> plans{filter(f.gt(alias->to_attribute()),inner),filter(f.gt(alias2->to_attribute()),outer),filter(all({f.gt(f.a),f.gt(generated)}),expand),filter(f.gt(f.a),sort)};
    for(size_t i=0;i<plans.size();++i){auto optimized=c::PushDownPredicates().apply(plans[i]);check(!optimized->fast_equals(*plans[i]),"native fixture must actually optimize");check(execute_task(f,plans[i],rows,i==3)==execute_task(f,optimized,rows,i==3),"native before/after result differs with NULL and duplicates");}
    Rows excluded{{-2,1},{-1,null},{null,1}};
    check(execute_task(f,plans[0],excluded).empty()&&execute_task(f,c::PushDownPredicates().apply(plans[0]),excluded).empty(),"all excluded input stays empty after pushdown");
}
} // namespace
int main(){try{Fixture f;project_and_aggregate(f);window_and_union(f);generic_unary(f);composition(f);native_equivalence(f);std::cout<<"NonJoin and composite predicate pushdown source contracts and native Task equivalence passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
