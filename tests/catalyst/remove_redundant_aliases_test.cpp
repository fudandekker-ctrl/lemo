#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/optimizer/remove_redundant_aliases.hpp"
#include "cspark/catalyst/optimizer/push_projection_through_union.hpp"
#include "cspark/catalyst/optimizer/remove_noop_operators.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/optimizer/optimizer_services.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/subquery.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include <iostream>

// Spark 4.0.1 fixed Optimizer.scala and RemoveRedundantAliasAndProjectSuite.
namespace {
using namespace cspark::catalyst;
using Expr=Expression::Ptr;
using LP=LogicalPlan::Ptr;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *fragment){
    try{action();}catch(const std::exception &error){if(std::string(error.what()).find(fragment)!=std::string::npos)return;throw;}
    throw std::runtime_error("expected rejection: "+std::string(fragment));
}
auto attr(const char *name,Metadata metadata={}){
    return std::make_shared<AttributeReference>(name,duckdb::LogicalType::INTEGER,true,std::move(metadata));
}
auto alias(Expr child,const char *name,std::optional<Metadata> metadata={}){
    return std::make_shared<Alias>(std::move(child),name,ExprId::new_expr_id(),std::vector<std::string>{},std::move(metadata));
}
auto project(Project::ProjectList values,LP input){return std::make_shared<Project>(std::move(values),std::move(input));}
Expr number(int n){return std::make_shared<Literal>(duckdb::Value::INTEGER(n));}
class SourceBatch final:public RuleExecutor<LogicalPlan>{
public:explicit SourceBatch(bool protect=true):protect_(protect){}
protected:
    std::string name()const override{return "SourceRemoveAliasOnlyProject";}
    std::vector<Batch>batches()const override{return {{"RemoveAliasOnlyProject",fixed_point(50),{
        std::make_shared<PushProjectionThroughUnion>(),std::make_shared<RemoveRedundantAliases>(protect_),
        std::make_shared<RemoveNoopOperators>()}}};}
private:const bool protect_;
};
class RewriteBatch final:public Optimizer{
public:
    explicit RewriteBatch(OptimizerSettings settings):Optimizer(nullptr,std::move(settings)){}
    Batch batch()const{return rewrite_subquery_batch();}
    std::vector<Batch>default_batches()const override{return {rewrite_subquery_batch()};}
};
class Unassembled final:public Optimizer{public:explicit Unassembled(OptimizerSettings settings):Optimizer(nullptr,std::move(settings)){};};
struct Fixture{
    duckdb::DuckDB database{nullptr};duckdb::Connection connection{database};
    AttributePtr a=attr("a"),b=attr("b");
    LP leaf=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
    cspark::CatalystExpressionCompiler compiler{connection,AttributeSeq({a,b})};
    Expr eq(Expr left,Expr right){return compiler.bind_comparison(std::make_shared<EqualTo>(left,right));}
    auto services(){
        auto result=std::make_shared<OptimizerServices>();
        result->predicate_subqueries.domain.bind_comparison=[&](const std::shared_ptr<const BinaryComparison>&e){return compiler.bind_comparison(e);};
        result->predicate_subqueries.first=[&](Expr e){return cspark::bind_native_first(connection,e,false);};
        result->limit_push_down.bind_add=[&](const std::shared_ptr<const Add>&e){return std::dynamic_pointer_cast<const Add>(cspark::bind_native_binary_arithmetic(connection,e));};
        return result;
    }
};
void ordinary_and_metadata(){
    Fixture f;RemoveRedundantAliases rule;
    auto pa=alias(f.a,"a"),pb=alias(f.b,"b");
    auto p=project({pa,pb},f.leaf);
    auto reduced=std::dynamic_pointer_cast<const Project>(rule.apply(p));
    check(reduced && reduced->project_list()==Project::ProjectList({f.a,f.b}),"remove only same-name top aliases");
    check(p->project_list()[0]==pa && rule.apply(reduced)==reduced,"input immutable and rule idempotent");
    check(SourceBatch().execute(p)==f.leaf,"source three-rule fixed point removes no-op Project");
    auto reordered=std::dynamic_pointer_cast<const Project>(SourceBatch().execute(project({pb,pa},f.leaf)));
    check(reordered && reordered->project_list()==Project::ProjectList({f.b,f.a}),"column order remains observable");
    auto calculation=cspark::bind_native_binary_arithmetic(f.connection,std::make_shared<Add>(f.b,number(1),EvalMode::Ansi));
    auto computed=alias(calculation,"calculated");
    auto mixed=std::dynamic_pointer_cast<const Project>(SourceBatch().execute(project({pa,computed},f.leaf)));
    check(mixed && mixed->project_list()[0]==f.a && mixed->project_list()[1]==computed,"source mixed computed Project retains calculation and cleans only attribute alias");
    auto differently_named=alias(f.a,"renamed");
    auto renamed_plan=project({differently_named},f.leaf);
    check(rule.apply(renamed_plan)==renamed_plan,"different output name retained");
    auto metadata=MetadataBuilder().put<std::string>("x","y").build();
    auto with_meta=project({alias(f.a,"a",metadata)},f.leaf);
    check(rule.apply(with_meta)==with_meta,"additional metadata retained");
    auto ma=attr("a",metadata);auto ml=std::make_shared<LocalRelation>(LogicalPlan::Attributes{ma});
    auto same_meta=std::dynamic_pointer_cast<const Project>(rule.apply(project({alias(ma,"a",metadata)},ml)));
    check(same_meta->project_list()[0]==ma,"explicit metadata equal to child may be removed");
    auto empty_meta=std::dynamic_pointer_cast<const Project>(rule.apply(project({alias(ma,"a",Metadata{})},ml)));
    check(empty_meta->project_list()[0]==ma,"source explicit empty metadata guard retained");
    auto nullable_name=pa->to_attribute()->with_name("presentation");
    auto filter=std::make_shared<Filter>(f.eq(nullable_name,number(1)),project({pa},f.leaf));
    TreeNodeTag<std::string>tag{"redundant-alias"};filter->set_tag_value(tag,std::string("kept"));
    auto out=std::dynamic_pointer_cast<const Filter>(rule.apply(filter));
    auto lhs=std::dynamic_pointer_cast<const AttributeReference>(out->condition()->children()[0]);
    check(lhs && lhs->expr_id()==f.a->expr_id() && lhs->name()=="presentation","ordinary mapping retains reference-place name");
    check(out->get_tag_value(tag)==filter->get_tag_value(tag),"plan tags retained");
    auto sum=cspark::bind_native_sum(f.connection,f.b)->to_aggregate_expression();
    auto agg=std::make_shared<Aggregate>(LogicalPlan::Expressions{pa},Aggregate::AggregateList{pa,alias(sum,"sum")},f.leaf);
    auto agg_out=std::dynamic_pointer_cast<const Aggregate>(rule.apply(agg));
    check(agg_out->grouping_expressions()[0]==f.a && agg_out->aggregate_expressions()[0]==f.a &&
        agg_out->aggregate_expressions()[1]==agg->aggregate_expressions()[1],"Aggregate grouping and output cleaned, computed aggregate retained");
    auto order=std::make_shared<SortOrder>(pa,SortDirection::ascending(),NullOrdering::nulls_first());
    auto win=std::make_shared<Window>(Window::WindowExpressions{pb},LogicalPlan::Expressions{pa},SortOrder::Ordering{order},f.leaf);
    auto win_out=std::dynamic_pointer_cast<const Window>(rule.apply(win));
    check(win_out->window_expressions()[0]==f.b && win_out->partition_spec()[0]==f.a &&
        win_out->order_spec()[0]->child()==pa,"Window top outputs/partition aliases cleaned, nested SortOrder alias retained");
    rejects([&]{rule.apply(nullptr);},"null plan");
}
void sequential_join_union_and_subquery(){
    Fixture f;RemoveRedundantAliases rule;
    auto a1=alias(f.a,"a"),a2=alias(f.a,"a");
    auto left=project({a1},f.leaf),right=project({a2},f.leaf);
    auto j=std::make_shared<Join>(left,right,std::make_shared<Inner>(),
        f.eq(a1->to_attribute()->with_name("presentation"),a2->to_attribute()),
        JoinHint{HintInfo{BROADCAST},HintInfo{SHUFFLE_MERGE}});
    auto out=std::dynamic_pointer_cast<const Join>(rule.apply(j));
    check(out->left()->output()[0]->expr_id()==f.a->expr_id() &&
        out->right()->output()[0]->expr_id()==a2->expr_id() && out->duplicate_resolved(),
        "new left output excludes right alias removal, preventing self-join identity collision");
    auto condition=std::dynamic_pointer_cast<const BinaryComparison>(*out->condition());
    check(std::dynamic_pointer_cast<const Attribute>(condition->left())->name()=="a" &&
        out->hint()==j->hint() && out->join_type()==j->join_type(),"Join mapping does not restore old cosmetic name; hints/type retained");
    auto direct_right=std::make_shared<Join>(left,f.leaf,std::make_shared<Inner>());
    auto protected_left=std::dynamic_pointer_cast<const Join>(rule.apply(direct_right));
    check(protected_left->left()->output()[0]->expr_id()==a1->expr_id(),"old right outputs protect left child identity");
    auto union_plan=std::make_shared<Union>(LogicalPlan::Children{left,right});
    auto union_out=std::dynamic_pointer_cast<const Union>(rule.apply(union_plan));
    check(union_out->children()[0]->output()[0]->expr_id()==a1->expr_id() &&
        union_out->children()[1]->output()[0]->expr_id()==f.a->expr_id(),"Union first output protected, later aliases removed");
    AliasProjectionOptions options;options.candidate_limit=7;
    auto same_union=std::make_shared<Union>(LogicalPlan::Children{left,left});
    auto sub=std::make_shared<Subquery>(same_union,true,options);
    auto sub_out=std::dynamic_pointer_cast<const Subquery>(rule.apply(sub));
    auto same_out=std::dynamic_pointer_cast<const Union>(sub_out->child());
    check(sub_out->correlated() &&
        same_out->children()[0]->output()[0]->expr_id()==a1->expr_id() &&
        same_out->children()[1]->output()[0]->expr_id()==f.a->expr_id(),"later Union child subtracts original first outputs even inside Subquery");
    auto only_a=project({a1->to_attribute()},project({a1,alias(f.b,"b")},f.leaf));
    auto boundary=std::make_shared<Subquery>(only_a,false,options);
    auto boundary_out=std::dynamic_pointer_cast<const Subquery>(SourceBatch().execute(boundary));
    auto outer_project=std::dynamic_pointer_cast<const Project>(boundary_out->child());
    auto lower_project=std::dynamic_pointer_cast<const Project>(outer_project->child());
    check(!boundary_out->correlated() && outer_project->output()[0]->expr_id()==a1->expr_id() &&
        lower_project->project_list()[0]==a1 && lower_project->project_list()[1]==f.b,
        "Subquery preserves exposed a alias while internal b alias can be removed");
    auto right_attribute=attr("right");auto right_leaf=std::make_shared<LocalRelation>(LogicalPlan::Attributes{right_attribute});
    auto right_alias=alias(right_attribute,"right");
    auto aliased_union=std::make_shared<Union>(LogicalPlan::Children{left,project({right_alias},right_leaf)});
    auto projected_union=project({a1->to_attribute()},aliased_union);
    auto combined=std::dynamic_pointer_cast<const Union>(SourceBatch().execute(projected_union));
    check(combined && combined->children()[0]->fast_equals(*left) && combined->children()[1]==right_leaf,
        "source PushProjectionThroughUnion + alias removal + no-op combination preserves first alias only");
    check(boundary_out && boundary_out->output()[0]->expr_id()==a1->expr_id(),"Subquery output identity retained through fixed point");
    auto scalar=std::make_shared<ScalarSubquery>(left);
    auto held=project({alias(scalar,"held")},std::make_shared<OneRowRelation>());
    check(rule.apply(held)==held && scalar->plan()==left,"held subquery plan is separate recursion scope");
}
LP reference_query(Fixture &f,bool nested){
    auto a1=alias(f.a,"a");auto p=project({a1},f.leaf);
    auto exists=std::make_shared<Exists>(std::make_shared<LocalRelation>(LogicalPlan::Attributes{f.a}),
        Expression::Children{a1->to_attribute()},ExprId::new_expr_id(),Expression::Children{f.eq(a1->to_attribute(),f.a)});
    if(nested){auto c=std::make_shared<CaseWhen>(CaseWhen::Branches{{exists,number(1)}},number(2));return project({alias(c,"result")},p);}
    return std::make_shared<Filter>(exists,p);
}
void subquery_reference_switch(){
    Fixture f;
    for(bool nested:{false,true}){
        auto input=reference_query(f,nested);
        check(RemoveRedundantAliases().apply(input)==input,"default true protects deeply nested subquery references");
        auto changed=RemoveRedundantAliases(false).apply(input);
        check(!changed->fast_equals(*input),"disabled source protection allows alias removal");
        auto expressions=changed->expressions();std::shared_ptr<const Exists> exists;
        for(const auto &e:expressions)e->foreach([&](const Expr &node){if(auto p=std::dynamic_pointer_cast<const Exists>(node))exists=p;});
        check(exists && exists->outer_attrs()[0]->references().contains(*f.a),"outer attributes rewritten when source switch disabled");
        auto comparison=std::dynamic_pointer_cast<const BinaryComparison>(exists->join_cond()[0]);
        check(comparison->left()->semantic_equals(*f.a) && comparison->right()->semantic_equals(*f.a),
            "source disabled behavior retains potential join identity collision, not silently repaired");
    }
}
void original_rewrite_batch(){
    Fixture f;auto services=f.services();OptimizerSettings settings;settings.services=services;
    RewriteBatch optimizer(settings);auto batch=optimizer.batch();
    const std::vector<std::string>names{"RewritePredicateSubquery","PushPredicateThroughJoin","LimitPushDown",
        "ColumnPruning","CollapseProject","RemoveRedundantAliases","RemoveNoopOperators"};
    check(batch.name=="RewriteSubquery" && batch.strategy.kind==Optimizer::Strategy::Kind::Once && batch.rules.size()==names.size(),"real original batch name/Once/seven rules");
    for(size_t i=0;i<names.size();++i)check(batch.rules[i]->rule_name()=="org.apache.spark.sql.catalyst.optimizer."+names[i],"original seven-rule order");
    auto p=project({alias(f.a,"a"),alias(f.b,"b")},f.leaf);
    check(optimizer.execute(p)==f.leaf,"real assembled batch removes alias-only Project");
    {
        auto exclusion_conf = cspark::sql::internal::SQLConf::get()->clone();
        exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.RemoveRedundantAliases");
        cspark::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
            check(RewriteBatch(settings).execute(p)->fast_equals(*p),"actual Optimizer exclusion leaves aliases");
        });
    }
    auto protected_query=reference_query(f,true);
    check(batch.rules[5]->apply(protected_query)==protected_query,"query services default subquery protection reaches rule");
    auto switched=std::make_shared<OptimizerServices>(*services);switched->exclude_subquery_refs_from_remove_redundant_aliases=false;
    auto alternate=settings;alternate.services=switched;
    check(!RewriteBatch(alternate).batch().rules[5]->apply(protected_query)->fast_equals(*protected_query),"query SQLConf snapshot false reaches rule");
    auto inner_attr=attr("inner");auto inner=std::make_shared<LocalRelation>(LogicalPlan::Attributes{inner_attr});
    auto outer=project({alias(f.a,"a")},f.leaf);
    auto outer_attribute=outer->output()[0];
    auto exists=std::make_shared<Exists>(inner,Expression::Children{outer_attribute},ExprId::new_expr_id(),
        Expression::Children{f.eq(outer_attribute,inner_attr)});
    auto filtered=std::make_shared<Filter>(exists,outer);
    auto rewritten=optimizer.execute(filtered);
    check(rewritten->exists([](const LP &node){return dynamic_cast<const Join*>(node.get())!=nullptr;}),"real seven-rule batch consumes EXISTS and creates Join");
    check(!rewritten->exists([](const LP &node){for(const auto &e:node->expressions())if(e->exists([](const Expr&p){return dynamic_cast<const Exists*>(p.get())!=nullptr;}))return true;return false;}),
        "actual subquery rewrite leaves no Exists marker in ordinary plan");
    rejects([&]{Unassembled(settings).execute(p);},"Operator Optimization");
}
}
int main(){ cspark::test::initialize_planner_conf();try{ordinary_and_metadata();sequential_join_union_and_subquery();subquery_reference_switch();original_rewrite_batch();
    std::cout<<"redundant aliases and original RewriteSubquery contracts passed\n";return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
