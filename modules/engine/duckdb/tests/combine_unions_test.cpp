#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/combine_unions.hpp"
#include "lemo/catalyst/optimizer/prune_filters.hpp"
#include "lemo/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "lemo/catalyst/optimizer/push_projection_through_union.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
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
void check(bool v,const char *message){if(!v)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *text){try{f();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected combine unions rejection");}
auto attr(const char *name,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,std::move(type));}
auto project(c::Project::ProjectList fields,Plan child,c::AliasProjectionOptions options={}){return planning_node<c::Project>(std::move(fields),std::move(child),options);}
auto union_plan(c::LogicalPlan::Children children,bool by_name=false,bool missing=false){return planning_node<c::Union>(std::move(children),by_name,missing);}
class Unstable final:public c::UnaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct c::NodeFactory<Unstable>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Expr input){return {capture_origin(),prepare_children(access,{input})};}
public:
    Unstable(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)){}
    bool deterministic()const override{return false;}d::LogicalType data_type()const override{return child()->data_type();}
    std::string node_name()const override{return "UnionUnstableFixture";}std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Ptr copy_with_children(Children children)const override{return planning_node<Unstable>(children.at(0));}
    bool same_parameters(const c::Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
};
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    e::PlanningBorrow<const c::AttributeReference>a=attr("a"),b=attr("b"),c1=attr("c"),d1=attr("d"),e1=attr("e"),f1=attr("f");
    e::PlanningBorrow<const c::LocalRelation>left=planning_node<c::LocalRelation>(Attrs{a,b}),right=planning_node<c::LocalRelation>(Attrs{c1,d1}),third=planning_node<c::LocalRelation>(Attrs{e1,f1});
    Expr coalesce(Expr value,int fallback=0){return planning_node<c::Coalesce>(c::Expression::Children{std::move(value),planning_node<c::Literal>(d::Value::INTEGER(fallback))});}
};
void basic_flattening(Fixture &f) {
    auto rule=planning_node<c::CombineUnions>();
    auto left=union_plan({union_plan({f.left,f.right}),f.third});auto right=union_plan({f.left,union_plan({f.right,f.third})});
    auto l=planning_cast<const c::Union>(rule->apply(left)),r=planning_cast<const c::Union>(rule->apply(right));
    check(l->children().to_vector()==c::LogicalPlan::Children{f.left,f.right,f.third}&&r->children().to_vector()==l->children().to_vector(),"left and right nested unions preserve source order");
    auto repeated=planning_cast<const c::Union>(rule->apply(union_plan({left,right})));
    check(repeated->children().to_vector()==c::LogicalPlan::Children{f.left,f.right,f.third,f.left,f.right,f.third},"flattening preserves duplicates rather than deduplicating branches");
    auto named=union_plan({f.left,f.left},true,false),missing=union_plan({f.left,f.left},true,true),position=union_plan({f.left,f.right});
    auto mixed=planning_cast<const c::Union>(rule->apply(union_plan({named,missing,position})));
    check(mixed->children().to_vector()==c::LogicalPlan::Children{named,missing,f.left,f.right},"different byName/allowMissingCol flags are barriers");
    auto named_flat=planning_cast<const c::Union>(rule->apply(union_plan({named,named},true,false)));
    check(named_flat->children().size()==4&&named_flat->by_name()&&!named_flat->allow_missing_col(),"same named-resolution flags can flatten");
    auto empty=union_plan({});check(rule->apply(empty)==empty,"empty descriptor is stable");
    auto singleton=planning_cast<const c::Union>(rule->apply(union_plan({union_plan({f.left})})));check(singleton->children().to_vector()==c::LogicalPlan::Children{f.left},"single child union remains a Union descriptor");
}
void distinct_scopes(Fixture &f) {
    auto rule=planning_node<c::CombineUnions>();auto inner=union_plan({f.left,f.right});auto distinct=planning_node<c::Distinct>(inner);
    auto all=planning_cast<const c::Union>(rule->apply(union_plan({distinct,f.third})));check(dynamic_cast<const c::Distinct *>((&*all->children()[0])),"UNION ALL keeps required inner distinct");
    auto top=planning_cast<const c::Distinct>(rule->apply(planning_node<c::Distinct>(union_plan({distinct,f.third}))));
    check(planning_cast<const c::Union>(top->child())->children().to_vector()==c::LogicalPlan::Children{f.left,f.right,f.third},"outer distinct allows redundant inner distinct flattening");
    auto full=planning_node<c::Deduplicate>(inner->output(),inner);auto partial=planning_node<c::Deduplicate>(Attrs{inner->output()[0]},inner);
    auto root=union_plan({full,f.third});auto full_top=planning_node<c::Deduplicate>(root->output(),root);
    auto dedup=planning_cast<const c::Deduplicate>(rule->apply(full_top));check(planning_cast<const c::Union>(dedup->child())->children().size()==3&&dedup->keys()==full_top->keys(),"all-output Deduplicate flattens inner all-output dedup and retains keys");
    auto partial_top=planning_node<c::Deduplicate>(Attrs{root->output()[0]},root);auto protected_top=planning_cast<const c::Deduplicate>(rule->apply(partial_top));
    check(dynamic_cast<const c::Deduplicate *>((&*planning_cast<const c::Union>(protected_top->child())->children()[0])),"partial-key outer dedup does not enable inner duplicate removal");
    auto protected_inner=planning_cast<const c::Distinct>(rule->apply(planning_node<c::Distinct>(union_plan({partial,f.third}))));
    check(dynamic_cast<const c::Deduplicate *>((&*planning_cast<const c::Union>(protected_inner->child())->children()[0])),"partial-key inner dedup remains even below outer Distinct");
    auto differing=planning_node<c::Distinct>(union_plan({f.left,f.right},true,false));auto barrier=planning_cast<const c::Distinct>(rule->apply(planning_node<c::Distinct>(union_plan({differing,f.third}))));
    check(dynamic_cast<const c::Distinct *>((&*planning_cast<const c::Union>(barrier->child())->children()[0])),"distinct wrapper does not bypass resolution-flag mismatch");
}
void projection_and_guards(Fixture &f) {
    auto rule=planning_node<c::CombineUnions>();auto inner=union_plan({f.left,f.right});auto alias=planning_node<c::Alias>(f.coalesce(f.a),"value",c::ExprId::new_expr_id(),std::vector<std::string>{"q"},c::MetadataBuilder().put("old",true).build());
    c::AliasProjectionOptions options;options.candidate_limit=13;options.empty_to_null_ordering_compatible=true;
    auto p=project({alias},inner,options);auto third=project({planning_node<c::Alias>(f.coalesce(f.e1),"value")},f.third);
    auto top=planning_node<c::Union>(c::LogicalPlan::Children{p,third},false,false,c::SetOperationOptions{false});
    auto result=planning_cast<const c::Union>(rule->apply(top));check(result->children().size()==3&&!result->options().lazy_output,"projection crosses nested Union and outer options survive arity change");
    auto first=planning_cast<const c::Project>(result->children()[0]),second=planning_cast<const c::Project>(result->children()[1]);
    check(first->project_list()[0]->expr_id()==alias->expr_id()&&second->project_list()[0]->expr_id()!=alias->expr_id()&&second->project_list()[0]->references()==c::AttributeSet(f.c1),"first alias identity survives while later branches receive fresh aliases and positional mapping");
    auto second_alias=planning_cast<const c::Alias>(second->project_list()[0]);
    check(second_alias->qualifier().empty()&&!second_alias->explicit_metadata()&&first->projection_options().candidate_limit==13&&!first->projection_options().empty_to_null_ordering_compatible,"shared projection helper resets later optional fields and stale native proof");
    auto lower_alias=planning_node<c::Alias>(f.coalesce(f.a),"lower");auto lower=project({lower_alias},inner);
    auto upper_alias=planning_node<c::Alias>(f.coalesce(lower_alias->to_attribute(),100),"upper");auto upper=project({upper_alias},lower);
    auto collapsed=planning_cast<const c::Union>(rule->apply(union_plan({upper,third})));
    for(size_t i=0;i<2;++i)check(!dynamic_cast<const c::Project *>((&*planning_cast<const c::Project>(collapsed->children()[i])->child())),"adjacent projections collapse before pushing through Union");
    auto volatile_p=project({planning_node<c::Alias>(planning_node<Unstable>(f.a),"v")},inner);
    auto blocked=planning_cast<const c::Union>(rule->apply(union_plan({volatile_p,third})));
    check(dynamic_cast<const c::Union *>((&*planning_cast<const c::Project>(blocked->children()[0])->child())),"non-deterministic Project is not duplicated");
    auto cast=f.compiler.bind_cast(planning_node<c::Cast>(f.a,d::LogicalType::BIGINT));auto expensive=planning_node<c::Alias>(cast,"big");
    auto expensive_lower=project({expensive},f.left);auto twice=project({expensive->to_attribute(),expensive->to_attribute()},expensive_lower);
    auto big_leaf=planning_node<c::LocalRelation>(Attrs{attr("big1",d::LogicalType::BIGINT),attr("big2",d::LogicalType::BIGINT)});
    c::CollapseProjectOptions force;force.always_inline=true;auto force_result=planning_cast<const c::Union>(planning_node<c::CombineUnions>(force)->apply(union_plan({twice,big_leaf})));
    check(dynamic_cast<const c::Project *>((&*planning_cast<const c::Project>(force_result->children()[0])->child())),"source alwaysInline=false remains authoritative even when general CollapseProject option is true");
    auto query=planning_node<c::LocalRelation>(Attrs{attr("scalar")});auto correlated=planning_node<c::ScalarSubquery>(query,c::Expression::Children{f.a});
    auto correlated_upper=project({planning_node<c::Alias>(correlated,"sub")},project({f.a,f.b},f.left));
    auto corr=planning_cast<const c::Union>(rule->apply(union_plan({correlated_upper,third})));
    check(dynamic_cast<const c::Project *>((&*planning_cast<const c::Project>(corr->children()[0])->child())),"correlated upper projection prevents collapse");
    auto unused_correlated=project({f.a,planning_node<c::Alias>(correlated,"sub")},f.left);auto select_a=project({f.a},unused_correlated);
    auto corr_lower=planning_cast<const c::Union>(rule->apply(union_plan({select_a,third})));
    check(dynamic_cast<const c::Project *>((&*planning_cast<const c::Project>(corr_lower->children()[0])->child())),"even unused correlated lower projection blocks collapse");
    auto uncorrelated=planning_node<c::ScalarSubquery>(query);auto uncorrelated_lower=project({f.a,planning_node<c::Alias>(uncorrelated,"sub")},f.left);
    auto allowed=planning_cast<const c::Union>(rule->apply(union_plan({project({f.a},uncorrelated_lower),third})));
    check(!dynamic_cast<const c::Project *>((&*planning_cast<const c::Project>(allowed->children()[0])->child())),"guard is correlated subqueries, not all subqueries");
}
void projected_distinct_and_casts(Fixture &f) {
    auto rule=planning_node<c::CombineUnions>();
    auto inner=union_plan({f.left,f.right});
    auto third=project({planning_node<c::Alias>(f.coalesce(f.e1),"value")},f.third);
    for(bool dedup:{false,true}) {
        Plan barrier=dedup?Plan(planning_node<c::Deduplicate>(inner->output(),inner)):Plan(planning_node<c::Distinct>(inner));
        auto projected=project({planning_node<c::Alias>(f.coalesce(f.a),"value")},barrier);
        auto outer=union_plan({projected,third});
        auto plain=planning_cast<const c::Union>(rule->apply(outer));
        check(plain->children()[0]==projected,"plain Union keeps projected duplicate removal scope");
        auto result=planning_cast<const c::Distinct>(rule->apply(planning_node<c::Distinct>(outer)));
        auto flattened=planning_cast<const c::Union>(result->child());
        check(flattened->children().size()==3,"outer Distinct permits projection through inner full duplicate removal");
        for(size_t i=0;i<2;++i) {
            auto p=planning_cast<const c::Project>(flattened->children()[i]);
            check(p&&p->child()==(i==0?f.left:f.right),"projected Distinct/Deduplicate becomes per-leaf projection");
            check(p->project_list()[0]->references()==c::AttributeSet(i==0?f.a:f.c1),"duplicate-scope projection remaps by position");
        }
    }
    auto partial=planning_node<c::Deduplicate>(Attrs{f.a},inner);
    auto protected_projection=project({planning_node<c::Alias>(f.coalesce(f.a),"value")},partial);
    auto protected_result=planning_cast<const c::Distinct>(rule->apply(planning_node<c::Distinct>(union_plan({protected_projection,third}))));
    check(planning_cast<const c::Union>(protected_result->child())->children()[0]==protected_projection,"projected partial-key dedup cannot be removed");
    const auto list = d::LogicalType::LIST(d::LogicalType::INTEGER);
    const auto strict = attr("xs", list)->with_type_annotations(c::TypeAnnotations::collection(list, false));
    const auto loose = attr("ys", list)->with_type_annotations(c::TypeAnnotations::collection(list, true));
    const auto branch = planning_node<c::LocalRelation>(Attrs{loose});
    const auto nested = union_plan({planning_node<c::LocalRelation>(Attrs{strict}), branch});
    const auto keep = project({nested->output()[0]}, nested);
    const auto guarded = planning_cast<const c::Union>(rule->apply(union_plan({keep, branch})));
    check(guarded && guarded->children().size() == 2 && guarded->children()[0] == keep,
        "CombineUnions preserves the projection above merged element nullability");
    const auto full = planning_node<c::Deduplicate>(nested->output(), nested);
    const auto projected = project({nested->output()[0]}, full);
    const auto outer = planning_node<c::Distinct>(union_plan({projected, branch}));
    const auto result = planning_cast<const c::Distinct>(rule->apply(outer));
    const auto retained = planning_cast<const c::Union>(result->child());
    check(retained && retained->children().size() == 2 && retained->children()[0] == projected,
        "Full-key deduplication does not permit projection through incompatible element types");
    // SPARK-37915 analyzed shape: native decimal casts inserted between nested Unions.
    std::vector<Plan> leaves;
    for(int scale:{1,2,3})leaves.push_back(planning_node<c::LocalRelation>(Attrs{attr("decimal",d::LogicalType::DECIMAL(18,scale))}));
    auto cast_to=[&](Plan child,int width,int scale){
        auto cast=f.compiler.bind_cast(planning_node<c::Cast>(child->output()[0],d::LogicalType::DECIMAL(width,scale)));
        return project({planning_node<c::Alias>(cast,"decimal")},child);
    };
    for(int mode:{0,1,2}) {
        Plan lower=union_plan({cast_to(leaves[0],19,2),cast_to(leaves[1],19,2)});
        if(mode==1)lower=planning_node<c::Distinct>(lower);
        if(mode==2)lower=planning_node<c::Deduplicate>(lower->output(),lower);
        Plan root=union_plan({cast_to(lower,20,3),cast_to(leaves[2],20,3)});
        if(mode==1)root=planning_node<c::Distinct>(root);
        if(mode==2)root=planning_node<c::Deduplicate>(root->output(),root);
        auto optimized=rule->apply(root);
        auto u=planning_cast<const c::Union>(mode==0?optimized:optimized->children()[0]);
        check(u&&u->children().size()==3,"decimal coercion projections do not prevent Union flattening");
        for(size_t i=0;i<3;++i) {
            auto p=planning_cast<const c::Project>(u->children()[i]);
            check(p && p->output()[0]->data_type()==d::LogicalType::DECIMAL(20,3), "decimal output retains its final native common type");
            auto alias=planning_cast<const c::Alias>(p->project_list()[0]);
            auto outer_cast=alias?planning_cast<const c::Cast>(alias->child()):decltype(planning_cast<const c::Cast>(alias->child())){};
            check(bool(outer_cast),"final decimal branch keeps its native Cast expression");
            if(i==2) {
                check(p->child()==leaves[i] && outer_cast->child()->semantic_equals(*leaves[i]->output()[0]),"last input retains its original single native cast projection");
            } else if(const auto lower_project=planning_cast<const c::Project>(p->child())) {
                const auto lower_alias=planning_cast<const c::Alias>(lower_project->project_list()[0]);
                const auto lower_cast=lower_alias?planning_cast<const c::Cast>(lower_alias->child()):decltype(outer_cast){};
                check(lower_project->child()==leaves[i] && lower_cast && lower_cast->throwable() && outer_cast->child()->semantic_equals(*lower_alias->to_attribute()) && lower_cast->child()->semantic_equals(*leaves[i]->output()[0]),
                    "native CanThrow qualification preserves eager inner Cast under a separate Project");
            } else {
                const auto inner_cast=planning_cast<const c::Cast>(outer_cast->child());
                check(p->child()==leaves[i] && inner_cast && !inner_cast->throwable() && inner_cast->child()->semantic_equals(*leaves[i]->output()[0]), "qualified nonthrowing inner cast may inline into the leaf projection");
            }
        }
        check(rule->apply(optimized)->fast_equals(*optimized),"decimal Union combination is stable");
    }
}
class Batches final:public c::RuleExecutor<c::LogicalPlan> {
    struct GCArgs{std::tuple<bool> fields;};friend struct c::NodeFactory<Batches>;
    static GCArgs prepare(e::PlanningOwnerAccess &,bool enabled=true){return {{enabled}};}
public:
    Batches(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name()const override{return "UnionCombinationBatchFixture";}
    std::vector<Batch>batches()const override{return {{"Subqueries",once,{planning_node<c::EliminateSubqueryAliases>()}},{"Union Pushdown",fixed_point(5),fields_.get<0>()?std::vector<Batch::RulePtr>{planning_node<c::CombineUnions>(),planning_node<c::PushProjectionThroughUnion>(),planning_node<c::PushPredicateThroughNonJoin>(),planning_node<c::PruneFilters>()}:std::vector<Batch::RulePtr>{}}};}
private:c::PlanningFields<bool> fields_;
};
void batch_and_edge_cases(Fixture &f) {
    auto inner=union_plan({f.left,f.right});auto alias=planning_node<c::Alias>(f.a,"chosen");auto p=project({alias},union_plan({inner,f.third}));
    auto optimized=planning_cast<const c::Union>(planning_node<Batches>()->execute(p));
    check(optimized->children().size()==3&&optimized->duplicate_resolved()&&planning_node<Batches>()->execute(optimized)->fast_equals(*optimized),"real batch combines nested unions and pushes projections to stable unique outputs");
    check(planning_node<Batches>(false)->execute(p)==p,"excluding optional rules keeps original plan");
    auto aliased=planning_node<c::SubqueryAlias>("union_source",union_plan({inner,f.third}));
    auto pass=planning_node<c::Filter>(c::Literal::true_literal(),aliased);
    auto passed=planning_cast<const c::Union>(planning_node<Batches>()->execute(pass));
    check(passed&&passed->children().to_vector()==c::LogicalPlan::Children{f.left,f.right,f.third},"complete source SetOperationSuite batch removes aliases and true branch filters after flattening");
    auto reject=planning_node<c::Filter>(c::Literal::false_literal(),union_plan({inner,f.third}));
    auto rejected=planning_cast<const c::Union>(planning_node<Batches>()->execute(reject));
    check(rejected&&rejected->children().size()==3,"false filter pushdown retains flattened Union descriptor");
    for(const auto &child:rejected->children())check(dynamic_cast<const c::LocalRelation *>((&*child))&&child->max_rows()==0,"source PruneFilters turns pushed false branch into empty relation");

    auto empty=union_plan({});auto constant=planning_node<c::Alias>(planning_node<c::Literal>(d::Value::INTEGER(1)),"one");auto empty_distinct=project({constant},planning_node<c::Distinct>(empty));auto other=project({constant},f.third);
    const auto preserved = planning_cast<const c::Distinct>(
        planning_node<c::CombineUnions>()->apply(planning_node<c::Distinct>(union_plan({empty_distinct, other}))));
    const auto branches = planning_cast<const c::Union>(preserved->child());
    check(branches && branches->children().size() == 2 && branches->children()[0] == empty_distinct,
        "Project Distinct empty Union retains guarded descriptor");
    auto empty_dedup=project({constant},planning_node<c::Deduplicate>(Attrs{},empty));
    rejects([&]{planning_node<c::CombineUnions>()->apply(planning_node<c::Distinct>(union_plan({empty_dedup,other})));},"requires a child");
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

std::vector<std::string> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(Inputs::Bindings{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}
void native_projections(Fixture &f) {
    auto inner=union_plan({f.left,f.right});auto lower_alias=planning_node<c::Alias>(f.coalesce(f.a),"lower");
    auto upper=project({planning_node<c::Alias>(f.coalesce(lower_alias->to_attribute(),100),"result")},project({lower_alias},inner));
    auto third=project({planning_node<c::Alias>(planning_node<c::Literal>(d::Value::INTEGER(99)),"result")},f.third);
    auto result=planning_cast<const c::Union>(planning_node<c::CombineUnions>()->apply(union_plan({upper,third})));
    const Rows rows{{1,2},{d::Value(d::LogicalType::INTEGER),4},{1,2}};const std::vector<Plan> leaves{f.left,f.right,f.third};
    for(size_t branch=0;branch<3;++branch) {
        auto actual=execute_branch(f,result->children()[branch],leaves[branch],rows);std::vector<std::string> expected;
        for(const auto &row:rows){auto oracle=f.connection.Query("SELECT "+(branch==2?std::string("99"):"coalesce(coalesce("+row[0].ToSQLString()+",0),100)"));if(oracle->HasError())oracle->ThrowError();auto values=oracle->Fetch();expected.push_back(values->GetValue(0,0).ToString());}
        check(actual==expected,"combined projection branches differ from independent native SQL oracle with NULL/duplicates");
    }
    // Executed per-branch Tasks only; no native Union/Distinct backend is claimed.
}
} // namespace

TEST(CatalystCombineUnions, BasicFlattening) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        basic_flattening(f);
    });
}

TEST(CatalystCombineUnions, DistinctScopes) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        distinct_scopes(f);
    });
}

TEST(CatalystCombineUnions, ProjectionAndGuards) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        projection_and_guards(f);
    });
}

TEST(CatalystCombineUnions, ProjectedDistinctAndCasts) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        projected_distinct_and_casts(f);
    });
}

TEST(CatalystCombineUnions, BatchAndEdgeCases) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        batch_and_edge_cases(f);
    });
}

TEST(CatalystCombineUnions, NativeProjections) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_projections(f);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
