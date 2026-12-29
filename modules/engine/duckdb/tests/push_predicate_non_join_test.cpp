#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/push_down_predicates.hpp"
#include "lemo/catalyst/optimizer/reorder_join.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/plans/logical/pivot.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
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
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *message){try{f();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected non-join failure");}
auto attr(const char *name,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,std::move(type));}
auto filter(Expr condition,Plan child){return planning_node<c::Filter>(condition,child);}
auto project(c::Project::ProjectList fields,Plan child){return planning_node<c::Project>(std::move(fields),child);}
Expr all(c::Expression::Children expressions){check(!expressions.empty(),"nonempty fixture conjunction");auto result=expressions.front();for(size_t i=1;i<expressions.size();++i)result=planning_node<c::And>(result,expressions[i]);return result;}
class Facts final:public c::UnaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<bool,bool> fields;};friend struct c::NodeFactory<Facts>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Expr child,bool stable=true,bool can_throw=false){return {capture_origin(),prepare_children(access,{child}),{stable,can_throw}};}
public:
    Facts(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    bool deterministic()const override{return fields_.get<0>();}bool throwable()const override{return fields_.get<1>();}
    d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    std::string node_name()const override{return "NonJoinFactsFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{UnaryExpression::Trace(visitor);fields_.Trace(visitor);}
protected:
    Ptr copy_with_children(Children children)const override{return planning_node<Facts>(children.at(0),fields_.get<0>(),fields_.get<1>());}
    bool same_parameters(const c::Expression &other)const override{const auto &value=static_cast<const Facts&>(other);return deterministic()==value.deterministic()&&throwable()==value.throwable();}
    size_t parameter_hash()const override{return deterministic()+2*throwable();}
private:c::PlanningFields<bool,bool> fields_;
};
struct Fixture{
    d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    e::PlanningBorrow<const c::AttributeReference> a=attr("a"),b=attr("b");e::PlanningBorrow<const c::LocalRelation> leaf=planning_node<c::LocalRelation>(Attrs{a,b});
    Expr gt(Expr value,int number=0){auto literal=planning_node<c::Literal>(value->data_type()==d::LogicalType::BIGINT?d::Value::BIGINT(number):d::Value::INTEGER(number));return compiler.bind_comparison(planning_node<c::GreaterThan>(value,literal));}
};
void project_and_aggregate(Fixture &f){
    auto rule=planning_node<c::PushPredicateThroughNonJoin>();
    auto x=planning_node<c::Alias>(f.a,"x");auto p=project({x,f.b},f.leaf);auto condition=f.gt(x->to_attribute());
    auto result=rule->apply_locally(filter(condition,p));
    check(result&&(*result)->fast_equals(*project({x,f.b},filter(f.gt(f.a),f.leaf))),"source Project alias replacement");
    auto unstable=planning_node<Facts>(condition,false);
    auto moved=rule->apply_locally(filter(unstable,p));
    auto moved_project=planning_cast<const c::Project>(*moved);auto moved_filter=planning_cast<const c::Filter>(moved_project->child());
    check(moved_filter&&!moved_filter->condition()->deterministic()&&moved_filter->condition()->references()==c::AttributeSet(f.a),"non-deterministic predicate may cross deterministic Project and is remapped");
    auto v=planning_node<c::Alias>(planning_node<Facts>(f.gt(f.b),false),"unused_volatile");
    auto bad_project=project({f.a,v},f.leaf);
    check(!rule->apply_locally(filter(f.gt(f.a),bad_project)),"unused non-deterministic Project field still blocks pushdown");
    auto conflict=planning_node<c::Exists>(f.leaf);
    check(!rule->apply_locally(filter(conflict,p)),"subquery output attribute overlap blocks Project pushdown");
    auto private_attr=attr("private");auto no_overlap=planning_node<c::Exists>(planning_node<c::LocalRelation>(Attrs{private_attr}));
    check(rule->apply_locally(filter(no_overlap,p)).has_value(),"disjoint subquery output is allowed");
    auto inside=project({planning_node<c::Alias>(planning_node<c::Literal>(d::Value::INTEGER(1)),"hidden")},f.leaf);
    check(rule->apply_locally(filter(planning_node<c::Exists>(inside),p)).has_value(),"conflict test uses only subquery output, without recursively treating hidden inner-plan columns as outer references");
    auto key=planning_node<c::Alias>(f.a,"key"),count=planning_node<c::Alias>(lemo::bind_native_count(f.connection,f.b)->to_aggregate_expression(),"n");
    auto agg=planning_node<c::Aggregate>(c::Expression::Children{f.a},c::Aggregate::AggregateList{key,count},f.leaf);
    auto key_pred=f.gt(key->to_attribute()),count_pred=f.gt(count->to_attribute());
    auto pushed=rule->apply_locally(filter(all({count_pred,key_pred}),agg));
    auto expected=filter(count_pred,planning_node<c::Aggregate>(agg->grouping_expressions(),agg->aggregate_expressions(),filter(f.gt(f.a),f.leaf),agg->hint()));
    check(pushed&&(*pushed)->fast_equals(*expected),"Aggregate grouping alias pushes while actual aggregate result stays above");
    auto constant=planning_node<c::Alias>(planning_node<c::Literal>(d::Value::INTEGER(1)),"constant");
    auto with_constant=planning_node<c::Aggregate>(c::Expression::Children{f.a},c::Aggregate::AggregateList{key,count,constant},f.leaf);
    check(dynamic_cast<const c::Aggregate *>((&**rule->apply_locally(filter(f.gt(constant->to_attribute()),with_constant)))),"an alias-to-constant has nonempty original references and may push");
    auto bare=filter(c::Literal::false_literal(),with_constant);auto unchanged=rule->apply_locally(bare);
    check(unchanged&&*unchanged==bare,"bare constant does not push through grouped Aggregate; matched no-op is preserved");
    auto global=planning_node<c::Aggregate>(c::Expression::Children{},c::Aggregate::AggregateList{count},f.leaf);
    check(!rule->apply_locally(filter(c::Literal::false_literal(),global)),"global Aggregate is not eligible");
    auto text=attr("text",d::LogicalType::VARCHAR);auto text_leaf=planning_node<c::LocalRelation>(Attrs{text});auto text_alias=planning_node<c::Alias>(text,"text_key");
    auto text_agg=planning_node<c::Aggregate>(c::Expression::Children{text},c::Aggregate::AggregateList{text_alias},text_leaf);
    auto cast=f.compiler.bind_cast(planning_node<c::Cast>(text_alias->to_attribute(),d::LogicalType::INTEGER));auto throwable=f.gt(cast);
    check(throwable->deterministic()&&throwable->throwable(),"real cast is deterministic and throwable");
    auto throwable_result=rule->apply_locally(filter(throwable,text_agg));
    check(throwable_result&&dynamic_cast<const c::Aggregate *>((&**throwable_result)),"Aggregate explicitly permits throwable grouping-key predicate");
}
void window_and_union(Fixture &f){
    auto rule=planning_node<c::PushPredicateThroughNonJoin>();
    auto output=planning_node<c::Alias>(f.b,"window_value");
    // Metadata fields only; this named fixture does not claim an executable window kernel.
    auto window=planning_node<c::Window>(c::Window::WindowExpressions{output},c::Expression::Children{f.a},c::SortOrder::Ordering{},f.leaf);
    auto part=f.gt(f.a),rest=f.gt(output->to_attribute());auto nd=planning_node<Facts>(f.gt(f.a),false);
    auto original=filter(all({nd,part,rest}),window);auto pushed=rule->apply_locally(original);
    auto expected=filter(all({rest,nd}),window->with_new_children({filter(part,f.leaf)}));
    check(pushed&&(*pushed)->fast_equals(*expected),"Window partitions all deterministic terms, including after nondeterministic term, and restores rest++nondeterministic order");
    auto compound=planning_node<c::Coalesce>(c::Expression::Children{f.a,planning_node<c::Literal>(d::Value::INTEGER(0))});
    auto bad_window=planning_node<c::Window>(c::Window::WindowExpressions{output},c::Expression::Children{compound},c::SortOrder::Ordering{},f.leaf);
    check(!rule->apply_locally(filter(part,bad_window)),"compound partition expression is not an AttributeReference source guard");
    auto x=attr("x"),y=attr("y");auto right=planning_node<c::LocalRelation>(Attrs{x,y});auto u=planning_node<c::Union>(f.leaf,right);
    auto filtered=rule->apply_locally(filter(all({nd,part}),u));
    auto expected_union=planning_node<c::Union>(filter(part,f.leaf),filter(f.gt(x),right));
    check(filtered&&(*filtered)->fast_equals(*filter(nd,expected_union)),"Union remaps deterministic predicate positions and retains nondeterminism above");
    const auto list = d::LogicalType::LIST(d::LogicalType::INTEGER);
    const auto strict = planning_node<c::AttributeReference>("items", list)->with_type_annotations(
        c::TypeAnnotations::collection(list, false));
    const auto loose = planning_node<c::AttributeReference>("other", list)->with_type_annotations(
        c::TypeAnnotations::collection(list, true));
    const auto mixed = planning_node<c::Union>(planning_node<c::LocalRelation>(Attrs{f.a, strict}),
        planning_node<c::LocalRelation>(Attrs{x, loose}));
    const auto retain = planning_node<c::IsNotNull>(mixed->output()[1]);
    const auto partial = rule->apply_locally(filter(all({retain, part}), mixed));
    const auto expected_partial = planning_node<c::Union>(filter(part, mixed->children()[0]),
        filter(f.gt(x), mixed->children()[1]));
    check(partial && (*partial)->fast_equals(*filter(retain, expected_partial)),
        "Union keeps only the predicate depending on merged list annotations above both branches");
    auto duplicate=planning_node<c::LocalRelation>(Attrs{f.a,f.a});auto dup_union=planning_node<c::Union>(duplicate,right);
    auto dup=planning_cast<const c::Union>(*rule->apply_locally(filter(part,dup_union)));
    check(planning_cast<const c::Filter>(dup->children()[1])->condition()->references()==c::AttributeSet(x),"first duplicate ExprId position wins instead of last-wins map");
    auto external=attr("outside");rejects([&]{rule->apply_locally(filter(f.gt(external),u));},"references escaped child");
    auto none=filter(nd,u);check(*rule->apply_locally(none)==none,"Union nondeterministic-only local match is unchanged");
}

// Planning-only Generator metadata; no row kernel is supplied by this fixture.
class GeneratorMetadata final:public c::Generator {
    struct GCArgs{PreparedOrigin origin;std::tuple<std::vector<cppgc::Member<const c::Expression>>> fields;};friend struct c::NodeFactory<GeneratorMetadata>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Expr input){return {capture_origin(),{{access.member(input)}}};}
public:
    GeneratorMetadata(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Generator(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    c::PlanningChildrenView<const c::Expression> children()const override{return member_view(fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{Generator::Trace(visitor);fields_.Trace(visitor);}
    d::LogicalType element_schema()const override{return d::LogicalType::STRUCT({{"value",d::LogicalType::INTEGER}});}
    std::string node_name()const override{return "GeneratorMetadataFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Ptr copy_with_children(Children children)const override{return planning_node<GeneratorMetadata>(children.at(0));}
    bool same_parameters(const c::Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
private:c::PlanningFields<std::vector<cppgc::Member<const c::Expression>>> fields_;
};
void generic_unary(Fixture &f) {
    auto rule=planning_node<c::PushPredicateThroughNonJoin>();
    auto generated=attr("generated");
    auto expand=planning_node<c::Expand>(c::Expand::Projections{{f.a,f.b},{f.a,planning_node<c::Literal>(d::Value::INTEGER(1))}},Attrs{f.a,generated},f.leaf);
    auto order=planning_node<c::SortOrder>(f.a,c::SortDirection::ascending(),c::NullOrdering::nulls_first());
    auto generator=planning_node<c::Generate>(planning_node<GeneratorMetadata>(f.b),std::vector<int32_t>{},false,std::nullopt,Attrs{generated},f.leaf);
    auto pivot=planning_node<c::Pivot>(c::Pivot::NamedList{f.a},f.b,c::Expression::Children{planning_node<c::Literal>(d::Value::INTEGER(1))},c::Expression::Children{f.b},f.leaf);
    std::vector<Plan> nodes{generator,pivot,
        planning_node<c::Distinct>(f.leaf),
        planning_node<c::Repartition>(3,true,f.leaf),
        planning_node<c::RepartitionByExpression>(c::Expression::Children{f.a},f.leaf,3),
        planning_node<c::RebalancePartitions>(c::Expression::Children{f.a},f.leaf),
        planning_node<c::Sort>(c::SortOrder::Ordering{order},false,f.leaf),expand};
    auto push=f.gt(f.a),rest=f.gt(generated);auto nd=planning_node<Facts>(push,false);
    for(const auto &node:nodes) {
        auto unary=planning_cast<const c::UnaryNode>(node);
        check(c::PushPredicateThroughNonJoin::can_push_through(*unary),"source unary whitelist");
        auto result=rule->apply_locally(filter(all({nd,push,rest}),node));
        auto expected=filter(all({rest,nd}),node->with_new_children({filter(push,f.leaf)}));
        check(result&&(*result)->fast_equals(*expected),"generic input-reference pushdown and residual order");
        auto unchanged=filter(nd,node);check(*rule->apply_locally(unchanged)==unchanged,"matched generic no-op preserves identity");
    }
    auto volatile_expand=planning_node<c::Expand>(c::Expand::Projections{{f.a,nd}},Attrs{f.a,generated},f.leaf);
    check(!rule->apply_locally(filter(push,volatile_expand)),"unused nondeterministic unary expression blocks pushdown");
    auto limit=planning_node<c::LocalLimit>(planning_node<c::Literal>(d::Value::INTEGER(2)),f.leaf);
    check(!rule->apply_locally(filter(push,limit)),"Limit remains outside source whitelist");
}
class OnePass final:public c::RuleExecutor<c::LogicalPlan> {
    struct GCArgs{};friend struct c::NodeFactory<OnePass>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:OnePass(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:RuleExecutor(access){}
protected:
    std::string name()const override{return "FilterPushdownOnePassFixture";}
    std::vector<Batch> batches()const override{return {{"OnePass",once,{planning_node<c::ReorderJoin>(),planning_node<c::PushDownPredicates>()}}};}
};
void composition(Fixture &f) {
    auto x=planning_node<c::Alias>(f.a,"x");auto y=planning_node<c::Alias>(x->to_attribute(),"y");
    auto inner=project({x,f.b},f.leaf);auto outer=project({y,f.b},inner);
    auto original=filter(f.gt(y->to_attribute()),outer);
    auto expected=project({y,f.b},project({x,f.b},filter(f.gt(f.a),f.leaf)));
    auto result=planning_node<OnePass>()->execute(original);
    if(!result->fast_equals(*expected))throw std::runtime_error("one source Once pass differs\nActual:\n"+result->tree_string()+"Expected:\n"+expected->tree_string());
    // CombineFilters wins orElse at this node; the rewritten root is not revisited.
    auto with_middle=filter(f.gt(y->to_attribute()),project({y,f.b},filter(f.gt(f.b),inner)));
    auto once_expected=project({y,f.b},filter(all({f.gt(f.b),f.gt(x->to_attribute())}),inner));
    check(planning_node<OnePass>()->execute(with_middle)->fast_equals(*once_expected),"source orElse and down traversal do not reapply NonJoin at the combined Filter root");
    auto right_attr=attr("right");auto right=planning_node<c::LocalRelation>(Attrs{right_attr});
    auto join=planning_node<c::Join>(f.leaf,right,planning_node<c::Inner>(),c::Literal::true_literal(),c::JoinHint::NONE);
    auto wrapped=project({x,f.b,right_attr},join);
    auto optimized=planning_node<c::PushDownPredicates>()->apply(filter(f.gt(x->to_attribute()),wrapped));
    auto expected_join=planning_node<c::Join>(filter(f.gt(f.a),f.leaf),right,planning_node<c::Inner>(),c::Literal::true_literal(),c::JoinHint::NONE);
    check(optimized->fast_equals(*project({x,f.b,right_attr},expected_join)),"composite enters Join branch after Project rewrite");
}
using Rows=std::vector<std::vector<d::Value>>;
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
    d::Value null(d::LogicalType::INTEGER);Rows rows{{-1,4},{0,5},{1,7},{1,7},{2,null},{null,8}};
    auto alias=planning_node<c::Alias>(f.a,"alias");auto inner=project({alias,f.b},f.leaf);
    auto alias2=planning_node<c::Alias>(alias->to_attribute(),"alias2");auto outer=project({alias2,f.b},inner);
    auto generated=attr("generated");auto expand=planning_node<c::Expand>(c::Expand::Projections{{f.a,f.b},{f.a,planning_node<c::Literal>(d::Value::INTEGER(1))}},Attrs{f.a,generated},f.leaf);
    auto order=planning_node<c::SortOrder>(f.a,c::SortDirection::ascending(),c::NullOrdering::nulls_first());
    auto sort=planning_node<c::Sort>(c::SortOrder::Ordering{order},false,f.leaf);
    std::vector<Plan> plans{filter(f.gt(alias->to_attribute()),inner),filter(f.gt(alias2->to_attribute()),outer),filter(all({f.gt(f.a),f.gt(generated)}),expand),filter(f.gt(f.a),sort)};
    for(size_t i=0;i<plans.size();++i){auto optimized=planning_node<c::PushDownPredicates>()->apply(plans[i]);check(!optimized->fast_equals(*plans[i]),"native fixture must actually optimize");check(execute_task(f,plans[i],rows,i==3)==execute_task(f,optimized,rows,i==3),"native before/after result differs with NULL and duplicates");}
    Rows excluded{{-2,1},{-1,null},{null,1}};
    check(execute_task(f,plans[0],excluded).empty()&&execute_task(f,planning_node<c::PushDownPredicates>()->apply(plans[0]),excluded).empty(),"all excluded input stays empty after pushdown");
}
} // namespace

TEST(CatalystPushPredicateNonJoin, ProjectAndAggregate) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        project_and_aggregate(f);
    });
}

TEST(CatalystPushPredicateNonJoin, WindowAndUnion) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        window_and_union(f);
    });
}

TEST(CatalystPushPredicateNonJoin, GenericUnary) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        generic_unary(f);
    });
}

TEST(CatalystPushPredicateNonJoin, Composition) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        composition(f);
    });
}

TEST(CatalystPushPredicateNonJoin, NativeEquivalence) {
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
