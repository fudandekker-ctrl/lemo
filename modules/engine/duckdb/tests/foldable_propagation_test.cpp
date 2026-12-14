#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/foldable_propagation.hpp"
#include "lemo/catalyst/optimizer/push_projection_through_union.hpp"
#include "lemo/catalyst/optimizer/null_propagation.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/optimizer/optimize_in.hpp"
#include "lemo/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "lemo/catalyst/analysis/cleanup_aliases.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/objects/assert_not_null.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include <duckdb/planner/binder.hpp>
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include "native_join_region_fixture.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <algorithm>
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using Expr=c::Expression::Ptr;using lemo::test::planning_node;
using lemo::test::planning_cast;
using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected NullPropagation rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}Expr null(){return literal(d::Value(d::LogicalType::INTEGER));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
Expr value(Plan plan){return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    e::PlanningBorrow<const c::AttributeReference>a=attr("a"),b=attr("b",false);Plan leaf=planning_node<c::LocalRelation>(Attrs{a,b});
};
auto named_project(c::Project::ProjectList list,Plan child){return planning_node<c::Project>(std::move(list),std::move(child));}
Expr equal(Fixture &f,Expr a,Expr b){return f.compiler.bind_equality(planning_node<c::EqualTo>(std::move(a),std::move(b)));}
class Executor final:public c::RuleExecutor<c::LogicalPlan>{
    struct GCArgs{};friend struct c::NodeFactory<Executor>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:Executor(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:RuleExecutor(access){}
protected:std::string name()const override{return "SourceFoldableBatch";}std::vector<Batch>batches()const override{return {{"Foldable Propagation",fixed_point(20),{planning_node<c::FoldablePropagation>()}}};}
};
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
class Handler final:public c::HintErrorHandler {
    struct GCArgs{};friend struct c::NodeFactory<Handler>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    Handler(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:HintErrorHandler(access){}
    void hint_not_recognized(const std::string &,const std::vector<Expr> &)const override{throw std::logic_error("unexpected hint");}
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &)const override{throw std::logic_error("unexpected hint relation");}
    void join_not_found_for_join_hint(const c::HintInfo &)const override{throw std::logic_error("missing hinted join");}
    void join_hint_not_supported(const c::HintInfo &,const std::string &)const override{throw std::logic_error("unsupported join hint");}
    void hint_overridden(const c::HintInfo &)const override{throw std::logic_error("overridden hint");}
};
class Backend final:public e::SparkPlannerBackend {
    struct GCArgs{std::tuple<cppgc::Member<const c::HintErrorHandler>> fields;};friend struct c::NodeFactory<Backend>;
    static GCArgs prepare(e::PlanningOwnerAccess &access){return {{access.member(planning_node<Handler>())}};}
public:
    Backend(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlannerBackend(access),fields_(std::move(args.fields)){}
    e::SparkPlan::Ptr make_aggregate(e::aggregate::AggregateExecRequest)const override{throw std::logic_error("no aggregate in pushdown fixture");}
    Expr normalize_key(const Expr &)const override{throw std::logic_error("no key normalization in pushdown fixture");}
    e::PlanningBorrow<const c::Literal> default_literal(const Expr &key)const override{check(key->data_type()==d::LogicalType::INTEGER,"native fixture integer key");return planning_node<c::Literal>(d::Value::INTEGER(0));}
    bool hash_key_supported(const Expr &key)const override{return key->data_type()==d::LogicalType::INTEGER;}
    bool orderable_keys(const c::Expression::Children &keys)const override{return std::all_of(keys.begin(),keys.end(),[](const Expr &key){return key->data_type()==d::LogicalType::INTEGER;});}
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler()const override{return c::CurrentAccess::get().local(fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlannerBackend::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<cppgc::Member<const c::HintErrorHandler>> fields_;
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const lemo::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}
std::vector<std::string> execute_task(Fixture &f,const Plan &logical,const Plan &left,const Plan &right,const Rows &lrows,const Rows &rrows){
    auto pl=planning_node<Input>(left->output()),pr=planning_node<Input>(right->output());
    auto inputs=planning_node<Inputs>(Inputs::Bindings{{left,pl},{right,pr}});
    e::JoinSelectionConfig config;config.join_selection.auto_broadcast_join_threshold=-1;
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{planning_node<e::JoinSelection>(config,planning_node<Backend>()),inputs,planning_node<e::BasicOperators>()});
    auto physical=planner->plan(logical).next();
    auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(physical);
    int left_builds=0,right_builds=0;
    auto binder = d::Binder::CreateBinder(*f.connection.context);
    lemo::NativeTaskRegionOptions options;
    options.binder = binder.get();
    options.allocate_index = [&] { return binder->GenerateTableIndex(); };
    lemo::NativeTaskInputBinding l{pl,[&](d::Connection &,const auto &allocate){++left_builds;return native_values(left->output(),lrows,allocate);}};
    lemo::NativeTaskInputBinding r{pr,[&](d::Connection &,const auto &allocate){++right_builds;return native_values(right->output(),rrows,allocate);}};
    auto native=lemo::test::native_rdd::compile_join_fixture(f.connection,prepared,l,r,options);native->ResolveOperatorTypes();
    check(left_builds==1&&right_builds==1,"one closed Task tree builds each source once, without intermediate materialization");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==logical->output().size(),"native Join output arity");
    for(size_t i=0;i<logical->output().size();++i)check(result->GetTypes()[i].EqualsIncludingCollation(logical->output()[i]->data_type()),"native Join preserves output types");
    std::vector<std::string> bag;
    for(size_t row=0;row<result->RowCount();++row){std::string value;for(size_t column=0;column<result->ColumnCount();++column){if(column)value+='|';auto v=result->Collection().GetValue(column,row);value+=v.IsNull()?"NULL":v.ToString();}bag.push_back(std::move(value));}
    std::sort(bag.begin(),bag.end());return bag;
}

std::vector<std::string> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(Inputs::Bindings{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}

class UnionExecutor final:public c::RuleExecutor<c::LogicalPlan>{
    struct GCArgs{};friend struct c::NodeFactory<UnionExecutor>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:UnionExecutor(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:RuleExecutor(access){}
protected:std::string name()const override{return "SourcePushProjectThroughUnion";}std::vector<Batch>batches()const override{return {{"Optimizer Batch",fixed_point(100),{planning_node<c::PushProjectionThroughUnion>(),planning_node<c::FoldablePropagation>()}}};}
};
void union_composition(Fixture &f){
    auto a=attr("a",true,d::LogicalType::VARCHAR),b=attr("b",true,d::LogicalType::VARCHAR);auto left=planning_node<c::LocalRelation>(Attrs{a}),right=planning_node<c::LocalRelation>(Attrs{b});
    auto bar=planning_node<c::Alias>(literal(d::Value("bar")),"b");auto right_project=named_project({bar},right);
    auto u=planning_node<c::Union>(c::LogicalPlan::Children{left,right_project},false,false);
    auto n=planning_node<c::Alias>(u->output()[0],"n");auto p=named_project({n},u);
    auto query=named_project({n->to_attribute(),planning_node<c::Alias>(literal(d::Value("dummy")),"dummy")},p);
    auto optimized=planning_cast<const c::Union>(planning_node<UnionExecutor>()->execute(query));check(bool(optimized),"source SPARK25450 batch moves projects into Union children");
    auto lp=planning_cast<const c::Project>(optimized->children()[0]),rp=planning_cast<const c::Project>(optimized->children()[1]);
    check(dynamic_cast<const c::AttributeReference *>((&*lp->project_list()[0])),"left Union branch retains its own dynamic n reference");
    auto constant=planning_cast<const c::Alias>(rp->project_list()[0]);check(constant&&constant->child()->fast_equals(*literal(d::Value("bar")))&&constant->expr_id()!=n->expr_id(),"SPARK25450 independent right Alias receives only right branch constant");
    Rows rows{{d::Value("left")},{d::Value(d::LogicalType::VARCHAR)},{d::Value("left")}};
    check(execute_branch(f,named_project({lp->output()[0]},lp),left,rows)==std::vector<std::string>{"left","NULL","left"},"source Union batch left branch fixed native Task values");
    check(execute_branch(f,named_project({rp->output()[0]},rp),right,rows)==std::vector<std::string>{"bar","bar","bar"},"source Union batch right branch fixed constants including NULL input");
}
void source_shapes(Fixture &f){
    auto one=planning_node<c::Alias>(number(1),"Y");auto lower=named_project({f.a,one,f.b},f.leaf);
    auto renamed=planning_cast<const c::Attribute>(one->to_attribute()->with_name("y"));
    auto upper=named_project({f.a,renamed,f.b},lower);auto result=planning_cast<const c::Project>(planning_node<Executor>()->execute(upper));
    auto alias=planning_cast<const c::Alias>(result->project_list()[1]);
    check(alias&&alias->child()->fast_equals(*number(1))&&alias->name()=="y"&&alias->expr_id()==one->expr_id(),"SPARK48419 preserves consumer spelling and original alias identity");
    check(result->project_list()[0]==f.a&&result->project_list()[2]==f.b,"non-foldable outputs remain references");
    auto sub=planning_node<c::SubqueryAlias>("T",lower);auto top=named_project({sub->output()[1]},sub);
    auto sub_result=planning_cast<const c::Project>(planning_node<Executor>()->execute(top));check(dynamic_cast<const c::Alias *>((&*sub_result->project_list()[0])),"propagate across SubqueryAlias");
    auto predicate=equal(f,one->to_attribute(),number(1));auto filter=planning_node<c::Filter>(predicate,lower);
    auto filtered=planning_cast<const c::Filter>(planning_node<Executor>()->execute(filter));auto comparison=planning_cast<const c::EqualTo>(filtered->condition());
    check(comparison&&comparison->left()->fast_equals(*number(1))&&comparison->right()->fast_equals(*number(1)),"Filter replacement followed by alias cleanup");
    auto order=f.compiler.bind_order(planning_node<c::SortOrder>(one->to_attribute(),c::SortDirection::ascending()));
    auto sorted=planning_node<c::Sort>(c::SortOrder::Ordering{order},false,lower);
    auto sort_result=planning_cast<const c::Sort>(planning_node<Executor>()->execute(sorted));check(sort_result->order()[0]->child()->fast_equals(*number(1)),"foldable ORDER BY key becomes literal");
    auto rebalance=planning_node<c::RebalancePartitions>(c::Expression::Children{one->to_attribute(),f.a},lower);
    auto rb=planning_cast<const c::RebalancePartitions>(planning_node<Executor>()->execute(rebalance));check(rb->partition_expressions()[0]->fast_equals(*number(1)),"SPARK37904 rewrites rebalance key");
    auto aggregate=planning_node<c::Aggregate>(c::Expression::Children{f.a,one->to_attribute()},c::Aggregate::AggregateList{f.a,one->to_attribute(),planning_node<c::Alias>(number(2),"c")},lower);
    auto agg_upper=named_project({aggregate->output()[0],aggregate->output()[2]},aggregate);auto agg_result=planning_cast<const c::Project>(planning_node<Executor>()->execute(agg_upper));
    check(dynamic_cast<const c::Alias *>((&*agg_result->project_list()[1])),"SPARK32951 propagates foldable Alias from Aggregate");
    auto rewritten_agg=planning_cast<const c::Aggregate>(agg_result->child());check(rewritten_agg->grouping_expressions()[1]->fast_equals(*number(1)),"aggregate grouping consumes input constant");
    e::PlanningBorrow<const c::Union> union_plan;
    // Build independent branch identities; Union itself does not export a common constant map.
    auto two=planning_node<c::Alias>(number(2),"Y");auto lower2=named_project({f.a,two,f.b},f.leaf);
    union_plan=planning_node<c::Union>(c::LogicalPlan::Children{named_project({one->to_attribute()},lower),named_project({two->to_attribute()},lower2)},false,false);
    auto union_top=named_project({union_plan->output()[0]},union_plan);auto union_result=planning_cast<const c::Project>(planning_node<Executor>()->execute(union_top));
    check(dynamic_cast<const c::AttributeReference *>((&*union_result->project_list()[0])),"Union barrier does not leak first branch constant");
    auto u=planning_cast<const c::Union>(union_result->child());for(const auto &branch:u->children())check(dynamic_cast<const c::Alias *>((&*static_cast<const c::Project &>(*branch).project_list()[0])),"Union children independently propagate constants");
    auto x=attr("x"),y=attr("y");auto expand=planning_node<c::Expand>(c::Expand::Projections{{one->to_attribute(),f.a},{null(),f.b}},Attrs{x,y},lower);
    auto expand_result=planning_cast<const c::Expand>(planning_node<Executor>()->execute(expand));
    check(expand_result->output()==expand->output()&&expand_result->projections()[0][0]->fast_equals(*number(1)),"Expand rewrites projections while preserving explicit output attributes");
    auto expand_top=named_project({x,y},expand);auto expanded=planning_cast<const c::Project>(planning_node<Executor>()->execute(expand_top));check(expanded->project_list()[0]==x,"fresh Expand output is not replaced by source Alias");
    check(planning_node<Executor>()->execute(result)->fast_equals(*result),"source FixedPoint20 converges");
    rejects([&]{planning_node<c::FoldablePropagation>()->apply(nullptr);},"null FoldablePropagation");
}
void join_and_streaming(Fixture &f){
    for(const auto &type:std::vector<c::JoinType::Ptr>{planning_node<c::Inner>(),planning_node<c::Cross>(),planning_node<c::LeftOuter>(),planning_node<c::RightOuter>(),planning_node<c::FullOuter>(),planning_node<c::LeftSemi>(),planning_node<c::LeftAnti>(),planning_node<c::LeftSingle>(),planning_node<c::ExistenceJoin>(attr("exists",false,d::LogicalType::BOOLEAN))}){
        auto l=planning_node<c::Alias>(number(1),"l"),r=planning_node<c::Alias>(number(2),"r");auto left=named_project({f.a,l},f.leaf),right=named_project({f.b,r},f.leaf);
        auto joined=planning_node<c::Join>(left,right,type,equal(f,l->to_attribute(),r->to_attribute()));
        c::Project::ProjectList outputs;for(const auto &a:joined->output())outputs.push_back(a);
        auto result=planning_cast<const c::Project>(planning_node<Executor>()->execute(named_project(outputs,joined)));
        for(size_t i=0;i<result->project_list().size();++i){auto id=outputs[i]->expr_id();if(id!=l->expr_id()&&id!=r->expr_id())continue;
            bool blocked=(id==l->expr_id()&&(dynamic_cast<const c::RightOuter *>((&*type))||dynamic_cast<const c::FullOuter *>((&*type))))||(id==r->expr_id()&&(dynamic_cast<const c::LeftOuter *>((&*type))||dynamic_cast<const c::LeftSingle *>((&*type))||dynamic_cast<const c::FullOuter *>((&*type))));
            check((dynamic_cast<const c::AttributeReference *>((&*result->project_list()[i]))!=nullptr)==blocked,"Join null-producing side constant must not escape above join");
        }
        auto j=planning_cast<const c::Join>(result->child());auto on=planning_cast<const c::EqualTo>(*j->condition());check(on->left()->fast_equals(*number(1))&&on->right()->fast_equals(*number(2)),"both constants may rewrite ON before nullable-side map is excluded");
    }
    // Adversarial mapping contract, deliberately not a duplicate-resolved SQL Join.
    auto id=c::ExprId::new_expr_id();auto lc=planning_node<c::Alias>(number(1),"lc",id),rc=planning_node<c::Alias>(number(2),"rc",id);
    auto duplicate=planning_node<c::Join>(named_project({f.a,lc},f.leaf),named_project({f.b,rc},f.leaf),planning_node<c::Inner>(),equal(f,lc->to_attribute(),rc->to_attribute()));
    check(!duplicate->duplicate_resolved(),"last-wins mapping probe is intentionally not executable analyzed SQL");
    auto merged=planning_cast<const c::Join>(planning_node<c::FoldablePropagation>()->apply(duplicate));auto merged_condition=planning_cast<const c::EqualTo>(*merged->condition());
    check(merged_condition->left()->fast_equals(*number(2))&&merged_condition->right()->fast_equals(*number(2)),"source left-then-right AttributeMap merge uses last representative for equal ExprId");
    // SPARK32635: only aliases exported by each immediate child's output map participate.
    auto a=f.a;auto hidden=planning_node<c::Alias>(number(2),"a",a->expr_id());auto right=named_project({f.b},named_project({f.b,hidden},f.leaf));auto left=named_project({a},f.leaf);
    auto original=planning_node<c::Join>(left,right,planning_node<c::LeftOuter>(),equal(f,f.b,a));
    auto result=planning_cast<const c::Join>(planning_node<Executor>()->execute(original));check((*result->condition())->fast_equals(**original->condition()),"SPARK32635 hidden Alias with overlapping ExprId cannot replace opposite child reference");
    for(bool ls:{false,true})for(bool rs:{false,true}){
        auto la=attr("la"),ra=attr("ra");auto ll=planning_node<c::LocalRelation>(Attrs{la},nullptr,ls),rr=planning_node<c::LocalRelation>(Attrs{ra},nullptr,rs);
        auto lc=planning_node<c::Alias>(number(1),"lc"),rc=planning_node<c::Alias>(number(1),"rc");
        auto lp=named_project({la,lc},ll),rp=named_project({ra,rc},rr);auto join=planning_node<c::Join>(lp,rp,planning_node<c::Inner>(),equal(f,lc->to_attribute(),rc->to_attribute()));
        auto actual=planning_cast<const c::Join>(planning_node<Executor>()->execute(join));auto on=planning_cast<const c::EqualTo>(*actual->condition());
        check((dynamic_cast<const c::AttributeReference *>((&*on->left()))!=nullptr)==(ls&&rs),"source Join streaming guard is OR, only both-streaming blocks propagation");
        auto agg=planning_node<c::Aggregate>(c::Expression::Children{lc->to_attribute()},c::Aggregate::AggregateList{lc->to_attribute()},lp);
        auto ar=planning_cast<const c::Aggregate>(planning_node<Executor>()->execute(agg));check((dynamic_cast<const c::AttributeReference *>((&*ar->grouping_expressions()[0]))!=nullptr)==ls,"streaming Aggregate blocks propagation across stateful boundary");
    }
}
void error_qualification(Fixture &f) {
    auto bad = f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("bad")), d::LogicalType::INTEGER));
    check(bad->foldable() && bad->deterministic() && bad->throwable(), "foldable error fixture is not rejected merely for volatility");
    auto alias = planning_node<c::Alias>(bad, "bad");
    auto base = named_project({alias}, f.leaf);
    for (bool limited : {false, true}) {
        Plan child = limited ? Plan(planning_node<c::LocalLimit>(number(1), base)) : Plan(base);
        auto conditional = planning_node<c::If>(c::Literal::false_literal(), alias->to_attribute(), number(7));
        for (const Expr &consumer : {Expr(alias->to_attribute()), Expr(conditional)}) {
            auto original = named_project({planning_node<c::Alias>(consumer, "out")}, child);
            // Spark FoldablePropagation always finishes with CleanupAliases.
            // Its explicit metadata normalization is independent of propagation.
            const auto expected = planning_node<c::CleanupAliases>()->apply(original);
            const auto actual = planning_node<Executor>()->execute(original);
            if (!actual->fast_equals(*expected)) throw std::runtime_error(
                "throwable foldable alias is not propagated into direct/conditional consumers across Limit\nOriginal:\n" +
                expected->tree_string() + "\nActual:\n" + actual->tree_string());
        }
    }
}
void native_projection_filter(Fixture &f){
    Rows rows{{d::Value(d::LogicalType::INTEGER),1},{2,3},{2,3},{4,5}};
    const std::vector<std::pair<Expr,std::string>> cases{{number(7),"7"},{null(),"NULL"},
        {planning_node<c::Coalesce>(c::Expression::Children{null(),number(7)}),"7"}};
    for(const auto &item:cases){
        auto named=planning_node<c::Alias>(item.first,"constant");auto base=named_project({f.a,named},f.leaf);
        auto filter=planning_node<c::Filter>(planning_node<c::IsNotNull>(named->to_attribute()),base);
        for(const Plan &child:std::vector<Plan>{base,filter}){
            auto original=named_project({named->to_attribute()},child);auto optimized=planning_node<Executor>()->execute(original);
            check(dynamic_cast<const c::Alias *>((&*static_cast<const c::Project &>(*optimized).project_list()[0])),"native projection case actually propagates foldable Alias");
            for(bool empty:{false,true}){
                const std::vector<std::string> expected(empty || (child==filter && item.second=="NULL") ? 0 : rows.size(),item.second);
                check(execute_branch(f,original,f.leaf,empty?Rows{}:rows)==expected &&
                      execute_branch(f,optimized,f.leaf,empty?Rows{}:rows)==expected,
                      "foldable projection/filter matches fixed values, NULL/duplicates/empty input");
            }
        }
    }
}
void native_join(Fixture &f){
    auto a=attr("a"),b=attr("b");auto left=planning_node<c::LocalRelation>(Attrs{a}),right=planning_node<c::LocalRelation>(Attrs{b});
    Rows lrows{{1},{2},{2},{d::Value(d::LogicalType::INTEGER)}},rrows{{2},{3},{d::Value(d::LogicalType::INTEGER)}};
    for(const auto &type:std::vector<c::JoinType::Ptr>{planning_node<c::Inner>(),planning_node<c::LeftOuter>(),planning_node<c::RightOuter>(),planning_node<c::FullOuter>(),planning_node<c::LeftSemi>(),planning_node<c::LeftAnti>(),planning_node<c::LeftSingle>()}){
        auto l=planning_node<c::Alias>(number(1),"lc"),r=planning_node<c::Alias>(number(2),"rc");auto lp=named_project({a,l},left),rp=named_project({b,r},right);
        auto joined=planning_node<c::Join>(lp,rp,type,equal(f,a,b),c::JoinHint{{},c::HintInfo{c::SHUFFLE_HASH}});c::Project::ProjectList outputs;for(auto &out:joined->output())outputs.push_back(out);auto original=named_project(outputs,joined);
        auto optimized=planning_node<Executor>()->execute(original);
        for(int mode=0;mode<3;++mode){const auto &ls=mode==1?Rows{}:lrows;const auto &rs=mode==2?Rows{}:rrows;
            const auto left_sql=std::string("SELECT a,1::INTEGER AS lc FROM (VALUES (1::INTEGER),(2),(2),(NULL)) t(a)")+(mode==1?" WHERE false":"");
            const auto right_sql=std::string("SELECT b,2::INTEGER AS rc FROM (VALUES (2::INTEGER),(3),(NULL)) t(b)")+(mode==2?" WHERE false":"");
            const bool left_only=dynamic_cast<const c::LeftSemi *>(&*type) || dynamic_cast<const c::LeftAnti *>(&*type);
            const std::string join_sql=dynamic_cast<const c::Inner *>(&*type)?"INNER JOIN":
                dynamic_cast<const c::RightOuter *>(&*type)?"RIGHT JOIN":
                dynamic_cast<const c::FullOuter *>(&*type)?"FULL OUTER JOIN":
                dynamic_cast<const c::LeftSemi *>(&*type)?"SEMI JOIN":
                dynamic_cast<const c::LeftAnti *>(&*type)?"ANTI JOIN":"LEFT JOIN";
            // The fixed right fixture has at most one match per non-NULL key,
            // so LEFT JOIN is also the independent oracle for LeftSingle here.
            auto oracle=f.connection.Query("SELECT l.a,l.lc"+std::string(left_only?"":",r.b,r.rc")+
                " FROM ("+left_sql+") l "+join_sql+" ("+right_sql+") r ON l.a=r.b");
            oracle->Complete();if(oracle->HasError())oracle->ThrowError();
            std::vector<std::string> expected;
            for(d::idx_t row=0;row<oracle->RowCount();++row){std::string text;
                for(d::idx_t col=0;col<oracle->ColumnCount();++col){if(col)text+='|';const auto cell=oracle->Collection().GetValue(col,row);text+=cell.IsNull()?"NULL":cell.ToString();}
                expected.push_back(std::move(text));}
            std::sort(expected.begin(),expected.end());
            check(execute_task(f,original,left,right,ls,rs)==expected && execute_task(f,optimized,left,right,ls,rs)==expected,
                "original and propagated native Join match independent SQL NULL/duplicate/empty result bag");}

    }
}
} // namespace

TEST(CatalystFoldablePropagation, SourceShapes) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        source_shapes(f);
    });
}

TEST(CatalystFoldablePropagation, JoinAndStreaming) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        join_and_streaming(f);
    });
}

TEST(CatalystFoldablePropagation, NativeJoin) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_join(f);
    });
}

TEST(CatalystFoldablePropagation, UnionComposition) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        union_composition(f);
    });
}

TEST(CatalystFoldablePropagation, NativeProjectionFilter) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_projection_filter(f);
    });
}

TEST(CatalystFoldablePropagation, ErrorQualification) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        error_qualification(f);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
