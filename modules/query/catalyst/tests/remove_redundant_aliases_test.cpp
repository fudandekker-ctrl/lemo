#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/remove_redundant_aliases.hpp"
#include "lemo/catalyst/optimizer/push_projection_through_union.hpp"
#include "lemo/catalyst/optimizer/remove_noop_operators.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>

// Spark 4.0.1 fixed Optimizer.scala and RemoveRedundantAliasAndProjectSuite.
namespace {
using namespace lemo::catalyst;
using Expr=Expression::Ptr;
using LP=LogicalPlan::Ptr;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *fragment){
    try{action();}catch(const std::exception &error){if(std::string(error.what()).find(fragment)!=std::string::npos)return;throw;}
    throw std::runtime_error("expected rejection: "+std::string(fragment));
}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
auto attr(const char *name,Metadata metadata={}){
    return make<AttributeReference>(name,duckdb::LogicalType::INTEGER,true,std::move(metadata));
}
auto alias(Expr child,const char *name,std::optional<Metadata> metadata={}){
    return make<Alias>(std::move(child),name,ExprId::new_expr_id(),std::vector<std::string>{},std::move(metadata));
}
auto project(Project::ProjectList values,LP input){return make<Project>(std::move(values),std::move(input));}
Expr number(int n){return make<Literal>(duckdb::Value::INTEGER(n));}
class SourceBatch final:public RuleExecutor<LogicalPlan>{
    struct GCArgs{std::tuple<bool>fields;};friend struct NodeFactory<SourceBatch>;
    static GCArgs prepare(PlanningOwnerAccess &,bool protect=true){return {{protect}};}
public:
    SourceBatch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "SourceRemoveAliasOnlyProject";}
    std::vector<Batch>batches()const override{return {{"RemoveAliasOnlyProject",fixed_point(50),{make<PushProjectionThroughUnion>(),make<RemoveRedundantAliases>(fields_.get<0>()),make<RemoveNoopOperators>()}}};}
private:PlanningFields<bool>fields_;
};
class RewriteBatch final:public Optimizer{
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<RewriteBatch>;
    static GCArgs prepare(PlanningOwnerAccess &access,OptimizerSettings settings){return {prepare_base(access,{},std::move(settings)),{}};}
public:
    RewriteBatch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
    Batch batch()const{return rewrite_subquery_batch();}
    std::vector<Batch>default_batches()const override{return {rewrite_subquery_batch()};}
private:PlanningFields<>fields_;
};
class Unassembled final:public Optimizer{
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<Unassembled>;
    static GCArgs prepare(PlanningOwnerAccess &access,OptimizerSettings settings){return {prepare_base(access,{},std::move(settings)),{}};}
public:
    Unassembled(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
private:PlanningFields<>fields_;
};
struct Fixture{
    duckdb::DuckDB database{nullptr};lemo::NativePlanningConnection lease;duckdb::Connection &connection;
    explicit Fixture(duckdb::DuckDB *retained=nullptr):lease(lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(retained?*retained:database))),connection(*lease.get()){}
    AttributePtr a=attr("a"),b=attr("b");
    LP leaf=make<LocalRelation>(LogicalPlan::Attributes{a,b});
    lemo::CatalystExpressionCompiler compiler{connection,AttributeSeq({a,b})};
    Expr eq(Expr left,Expr right){return compiler.bind_comparison(make<EqualTo>(left,right));}
    auto services(){
        auto access=CurrentAccess::get();OptimizerServices::Arguments args;
        using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,LogicalPlan::Attributes>;
        auto captures=Captures(qualify_native(lease),LogicalPlan::Attributes{a,b});
        args.predicate_subqueries.domain.bind_comparison=CorrelationComparisonBinder::make(access,captures,[](PlanningOwnerAccess &,const Captures &values,PlanningBorrow<const BinaryComparison> e)->PlanningBorrow<const BinaryComparison>{return lemo::CatalystExpressionCompiler(*std::get<0>(values).get().get(),AttributeSeq(std::get<1>(values))).bind_comparison(e);});
        args.predicate_subqueries.first=decltype(args.predicate_subqueries.first)::make(access,captures,[](PlanningOwnerAccess &,const Captures &values,Expr e)->PlanningBorrow<const AggregateFunction>{return lemo::bind_native_first(*std::get<0>(values).get().get(),e,false);});
        args.limit_push_down.bind_add=LimitPushDownOptions::AddBinder::make(access,captures,[](PlanningOwnerAccess &access,const Captures &values,const PlanningBorrow<const Add> &e)->PlanningBorrow<const Add>{return access.cast<const Add>(lemo::bind_native_binary_arithmetic(*std::get<0>(values).get().get(),e));});
        return make<OptimizerServices>(args);
    }
};
void ordinary_and_metadata(){
    Fixture f;auto rule=make<RemoveRedundantAliases>();
    auto pa=alias(f.a,"a"),pb=alias(f.b,"b");
    auto p=project({pa,pb},f.leaf);
    auto reduced=cast<const Project>(rule->apply(p));
    check(reduced && reduced->project_list().to_vector()==Project::ProjectList({f.a,f.b}),"remove only same-name top aliases");
    check(p->project_list()[0]==pa && rule->apply(reduced)==reduced,"input immutable and rule idempotent");
    check(make<SourceBatch>()->execute(p)==f.leaf,"source three-rule fixed point removes no-op Project");
    auto reordered=cast<const Project>(make<SourceBatch>()->execute(project({pb,pa},f.leaf)));
    check(reordered && reordered->project_list().to_vector()==Project::ProjectList({f.b,f.a}),"column order remains observable");
    auto calculation=lemo::bind_native_binary_arithmetic(f.connection,make<Add>(f.b,number(1),EvalMode::Ansi));
    auto computed=alias(calculation,"calculated");
    auto mixed=cast<const Project>(make<SourceBatch>()->execute(project({pa,computed},f.leaf)));
    check(mixed && mixed->project_list()[0]==f.a && mixed->project_list()[1]==computed,"source mixed computed Project retains calculation and cleans only attribute alias");
    auto differently_named=alias(f.a,"renamed");
    auto renamed_plan=project({differently_named},f.leaf);
    check(rule->apply(renamed_plan)==renamed_plan,"different output name retained");
    auto metadata=MetadataBuilder().put<std::string>("x","y").build();
    auto with_meta=project({alias(f.a,"a",metadata)},f.leaf);
    check(rule->apply(with_meta)==with_meta,"additional metadata retained");
    auto ma=attr("a",metadata);auto ml=make<LocalRelation>(LogicalPlan::Attributes{ma});
    auto same_meta=cast<const Project>(rule->apply(project({alias(ma,"a",metadata)},ml)));
    check(same_meta->project_list()[0]==ma,"explicit metadata equal to child may be removed");
    auto empty_meta=cast<const Project>(rule->apply(project({alias(ma,"a",Metadata{})},ml)));
    check(empty_meta->project_list()[0]==ma,"source explicit empty metadata guard retained");
    auto nullable_name=pa->to_attribute()->with_name("presentation");
    auto filter=make<Filter>(f.eq(nullable_name,number(1)),project({pa},f.leaf));
    TreeNodeTag<std::string>tag{"redundant-alias"};filter->set_tag_value(tag,std::string("kept"));
    auto out=cast<const Filter>(rule->apply(filter));
    auto lhs=cast<const AttributeReference>(out->condition()->children()[0]);
    check(lhs && lhs->expr_id()==f.a->expr_id() && lhs->name()=="presentation","ordinary mapping retains reference-place name");
    check(out->get_tag_value(tag)==filter->get_tag_value(tag),"plan tags retained");
    auto sum=lemo::bind_native_sum(f.connection,f.b)->to_aggregate_expression();
    auto agg=make<Aggregate>(LogicalPlan::Expressions{pa},Aggregate::AggregateList{pa,alias(sum,"sum")},f.leaf);
    auto agg_out=cast<const Aggregate>(rule->apply(agg));
    check(agg_out->grouping_expressions()[0]==f.a && agg_out->aggregate_expressions()[0]==f.a &&
        agg_out->aggregate_expressions()[1]==agg->aggregate_expressions()[1],"Aggregate grouping and output cleaned, computed aggregate retained");
    auto order=make<SortOrder>(pa,SortDirection::ascending(),NullOrdering::nulls_first());
    auto win=make<Window>(Window::WindowExpressions{pb},LogicalPlan::Expressions{pa},SortOrder::Ordering{order},f.leaf);
    auto win_out=cast<const Window>(rule->apply(win));
    check(win_out->window_expressions()[0]==f.b && win_out->partition_spec()[0]==f.a &&
        win_out->order_spec()[0]->child()==pa,"Window top outputs/partition aliases cleaned, nested SortOrder alias retained");
    rejects([&]{rule->apply(nullptr);},"null plan");
}
void sequential_join_union_and_subquery(){
    Fixture f;auto rule=make<RemoveRedundantAliases>();
    auto a1=alias(f.a,"a"),a2=alias(f.a,"a");
    auto left=project({a1},f.leaf),right=project({a2},f.leaf);
    auto j=make<Join>(left,right,make<Inner>(),
        f.eq(a1->to_attribute()->with_name("presentation"),a2->to_attribute()),
        JoinHint{HintInfo{BROADCAST},HintInfo{SHUFFLE_MERGE}});
    auto out=cast<const Join>(rule->apply(j));
    check(out->left()->output()[0]->expr_id()==f.a->expr_id() &&
        out->right()->output()[0]->expr_id()==a2->expr_id() && out->duplicate_resolved(),
        "new left output excludes right alias removal, preventing self-join identity collision");
    auto condition=cast<const BinaryComparison>(*out->condition());
    check(cast<const Attribute>(condition->left())->name()=="a" &&
        out->hint()==j->hint() && out->join_type()==j->join_type(),"Join mapping does not restore old cosmetic name; hints/type retained");
    auto direct_right=make<Join>(left,f.leaf,make<Inner>());
    auto protected_left=cast<const Join>(rule->apply(direct_right));
    check(protected_left->left()->output()[0]->expr_id()==a1->expr_id(),"old right outputs protect left child identity");
    auto union_plan=make<Union>(LogicalPlan::Children{left,right});
    auto union_out=cast<const Union>(rule->apply(union_plan));
    check(union_out->children()[0]->output()[0]->expr_id()==a1->expr_id() &&
        union_out->children()[1]->output()[0]->expr_id()==f.a->expr_id(),"Union first output protected, later aliases removed");
    AliasProjectionOptions options;options.candidate_limit=7;
    auto same_union=make<Union>(LogicalPlan::Children{left,left});
    auto sub=make<Subquery>(same_union,true,options);
    auto sub_out=cast<const Subquery>(rule->apply(sub));
    auto same_out=cast<const Union>(sub_out->child());
    check(sub_out->correlated() &&
        same_out->children()[0]->output()[0]->expr_id()==a1->expr_id() &&
        same_out->children()[1]->output()[0]->expr_id()==f.a->expr_id(),"later Union child subtracts original first outputs even inside Subquery");
    auto only_a=project({a1->to_attribute()},project({a1,alias(f.b,"b")},f.leaf));
    auto boundary=make<Subquery>(only_a,false,options);
    auto boundary_out=cast<const Subquery>(make<SourceBatch>()->execute(boundary));
    auto outer_project=cast<const Project>(boundary_out->child());
    auto lower_project=cast<const Project>(outer_project->child());
    check(!boundary_out->correlated() && outer_project->output()[0]->expr_id()==a1->expr_id() &&
        lower_project->project_list()[0]==a1 && lower_project->project_list()[1]==f.b,
        "Subquery preserves exposed a alias while internal b alias can be removed");
    auto right_attribute=attr("right");auto right_leaf=make<LocalRelation>(LogicalPlan::Attributes{right_attribute});
    auto right_alias=alias(right_attribute,"right");
    auto aliased_union=make<Union>(LogicalPlan::Children{left,project({right_alias},right_leaf)});
    auto projected_union=project({a1->to_attribute()},aliased_union);
    auto combined=cast<const Union>(make<SourceBatch>()->execute(projected_union));
    check(combined && combined->children()[0]->fast_equals(*left) && combined->children()[1]==right_leaf,
        "source PushProjectionThroughUnion + alias removal + no-op combination preserves first alias only");
    check(boundary_out && boundary_out->output()[0]->expr_id()==a1->expr_id(),"Subquery output identity retained through fixed point");
    auto scalar=make<ScalarSubquery>(left);
    auto held=project({alias(scalar,"held")},make<OneRowRelation>());
    check(rule->apply(held)==held && scalar->plan()==left,"held subquery plan is separate recursion scope");
}
LP reference_query(Fixture &f,bool nested){
    auto a1=alias(f.a,"a");auto p=project({a1},f.leaf);
    auto exists=make<Exists>(make<LocalRelation>(LogicalPlan::Attributes{f.a}),
        Expression::Children{a1->to_attribute()},ExprId::new_expr_id(),Expression::Children{f.eq(a1->to_attribute(),f.a)});
    if(nested){auto c=make<CaseWhen>(CaseWhen::Branches{{exists,number(1)}},number(2));return project({alias(c,"result")},p);}
    return make<Filter>(exists,p);
}
void subquery_reference_switch(){
    Fixture f;
    for(bool nested:{false,true}){
        auto input=reference_query(f,nested);
        check(make<RemoveRedundantAliases>()->apply(input)==input,"default true protects deeply nested subquery references");
        auto changed=make<RemoveRedundantAliases>(false)->apply(input);
        check(!changed->fast_equals(*input),"disabled source protection allows alias removal");
        auto expressions=changed->expressions();PlanningBorrow<const Exists> exists;
        for(const auto &e:expressions)e->foreach([&](const Expr &node){if(auto p=cast<const Exists>(node))exists=p;});
        check(exists && exists->outer_attrs()[0]->references().contains(*f.a),"outer attributes rewritten when source switch disabled");
        auto comparison=cast<const BinaryComparison>(exists->join_cond()[0]);
        check(comparison->left()->semantic_equals(*f.a) && comparison->right()->semantic_equals(*f.a),
            "source disabled behavior retains potential join identity collision, not silently repaired");
    }
}
auto original_rewrite_batch(duckdb::DuckDB &database){
    Fixture f(&database);auto services=f.services();OptimizerSettings settings;settings.services=services;
    auto optimizer=make<RewriteBatch>(settings);auto batch=optimizer->batch();
    const std::vector<std::string>names{"RewritePredicateSubquery","PushPredicateThroughJoin","LimitPushDown",
        "ColumnPruning","CollapseProject","RemoveRedundantAliases","RemoveNoopOperators"};
    check(batch.name=="RewriteSubquery" && batch.strategy.kind==Optimizer::Strategy::Kind::Once && batch.rules.size()==names.size(),"real original batch name/Once/seven rules");
    for(size_t i=0;i<names.size();++i)check(batch.rules[i]->rule_name()=="org.apache.spark.sql.catalyst.optimizer."+names[i],"original seven-rule order");
    auto p=project({alias(f.a,"a"),alias(f.b,"b")},f.leaf);
    check(optimizer->execute(p)==f.leaf,"real assembled batch removes alias-only Project");
    {
        auto exclusion_conf = lemo::sql::internal::SQLConf::get()->clone();
        exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.RemoveRedundantAliases");
        lemo::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
            check(make<RewriteBatch>(settings)->execute(p)->fast_equals(*p),"actual Optimizer exclusion leaves aliases");
        });
    }
    auto protected_query=reference_query(f,true);
    check(batch.rules[5]->apply(protected_query)==protected_query,"query services default subquery protection reaches rule");
    auto alternate_values=services->values();alternate_values.exclude_subquery_refs_from_remove_redundant_aliases=false;auto switched=make<OptimizerServices>(alternate_values);
    auto alternate=settings;alternate.services=switched;
    check(!make<RewriteBatch>(alternate)->batch().rules[5]->apply(protected_query)->fast_equals(*protected_query),"query SQLConf snapshot false reaches rule");
    auto inner_attr=attr("inner");auto inner=make<LocalRelation>(LogicalPlan::Attributes{inner_attr});
    auto outer=project({alias(f.a,"a")},f.leaf);
    auto outer_attribute=outer->output()[0];
    auto exists=make<Exists>(inner,Expression::Children{outer_attribute},ExprId::new_expr_id(),
        Expression::Children{f.eq(outer_attribute,inner_attr)});
    auto filtered=make<Filter>(exists,outer);
    auto rewritten=optimizer->execute(filtered);
    check(rewritten->exists([](const LP &node){return dynamic_cast<const Join*>(node.operator->())!=nullptr;}),"real seven-rule batch consumes EXISTS and creates Join");
    check(!rewritten->exists([](const LP &node){for(const auto &e:node->expressions())if(e->exists([](const Expr&p){return dynamic_cast<const Exists*>(p.operator->())!=nullptr;}))return true;return false;}),
        "actual subquery rewrite leaves no Exists marker in ordinary plan");
    rejects([&]{make<Unassembled>(settings)->execute(p);}, "EliminateOuterJoin requires native constant evaluation");
    return optimizer;
}
}

static int run_contract() {
 lemo::test::initialize_planner_conf();try{duckdb::DuckDB database(nullptr);lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([&](PlanningOwnerAccess &){ordinary_and_metadata();sequential_join_union_and_subquery();subquery_reference_switch();return original_rewrite_batch(database);});heap.collect();heap.invoke([&](PlanningOwnerAccess &access){auto a=attr("retained");auto leaf=make<LocalRelation>(LogicalPlan::Attributes{a});auto optimizer=access.borrow(root);check(optimizer->batch().rules.size()==7 && optimizer->execute(project({alias(a,"retained")},leaf))==leaf,"Root retains seven-rule services and actual alias cleanup across frames");});
    std::cout<<"redundant aliases and original RewriteSubquery contracts passed\n";return 0;}catch(const std::exception &error){ADD_FAILURE() <<error.what()<<'\n';return 1;}
    return 0;
}

TEST(CatalystRemoveRedundantAliases, AliasRestorationAcrossNativeOptimizerFrames) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
