#include "gtest_runner.hpp"
#include "lemo/catalyst/optimizer/remove_noop_operators.hpp"
#include "lemo/catalyst/util/schema_utils.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/lambda_function.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast_node(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}namespace d=duckdb;using Plan=LogicalPlan::Ptr;
void check(bool v,const char *message){if(!v)throw std::runtime_error(message);}
auto attr(const char *name){return make<AttributeReference>(name,d::LogicalType::INTEGER);}
class Once final:public RuleExecutor<LogicalPlan>{
    struct GCArgs {};friend struct NodeFactory<Once>;static GCArgs prepare(PlanningOwnerAccess &) {return {};}
public:Once(PlanningOwnerAccess &access,GCArgs &&) noexcept : RuleExecutor(access) {}
protected:
    std::string name()const override{return "RemoveNoopOperatorsSourceSuiteFixture";}
    std::vector<Batch>batches()const override{return {{"RemoveNoopOperators",once,{make<RemoveNoopOperators>()}}};}
};
void run(){
    auto a=attr("a"),b=attr("b"),c=attr("c");auto leaf=make<LocalRelation>(LogicalPlan::Attributes{a,b,c});
    auto lower=make<Project>(Project::ProjectList{a,b,c},leaf);auto upper=make<Project>(Project::ProjectList{a,b,c},lower);
    check(make<Once>()->execute(upper)==leaf,"source Once removes continuous identity Projects in one upward pass");
    auto window=make<Window>(Window::WindowExpressions{},Expression::Children{},SortOrder::Ordering{},leaf);
    auto outer_window=make<Window>(Window::WindowExpressions{},Expression::Children{},SortOrder::Ordering{},window);
    check(make<Once>()->execute(outer_window)==leaf,"source Once removes continuous empty Windows in one upward pass");
    auto nonempty=make<Window>(Window::WindowExpressions{make<Alias>(b,"w")},Expression::Children{a},SortOrder::Ordering{},leaf);
    check(make<RemoveNoopOperators>()->apply(nonempty)==nonempty,"nonempty Window remains; metadata fixture does not claim a window kernel");
    auto computation=make<Coalesce>(Expression::Children{a,make<Literal>(d::Value::INTEGER(10))});
    auto alias=make<Alias>(computation,"old",ExprId::new_expr_id(),std::vector<std::string>{"q"},MetadataBuilder().put("keep",true).build(),std::vector<std::string>{"ignored"});
    AliasProjectionOptions options;options.candidate_limit=7;
    auto calculated=make<Project>(Project::ProjectList{alias},leaf,options);
    auto desired=alias->to_attribute()->with_name("NEW");auto rename=make<Project>(Project::ProjectList{desired},calculated);
    auto restored=cast_node<const Project>(make<Once>()->execute(rename));auto restored_alias=cast_node<const Alias>(restored->project_list()[0]);
    check(restored->child()==leaf&&restored_alias->name()=="NEW"&&restored_alias->expr_id()==alias->expr_id()&&restored_alias->child()==computation,"SPARK-36353 pushes required name into child Project while retaining computation identity");
    check(restored_alias->qualifier()==alias->qualifier()&&restored_alias->explicit_metadata()==alias->explicit_metadata()&&restored_alias->non_inheritable_metadata_keys()==alias->non_inheritable_metadata_keys()&&restored->projection_options().candidate_limit==7,"name restore preserves Alias fields and Project query configuration");
    auto aggregate=make<Aggregate>(Expression::Children{a},Aggregate::AggregateList{alias},leaf);
    auto aggregate_rename=make<Project>(Project::ProjectList{desired},aggregate);
    auto restored_agg=cast_node<const Aggregate>(make<RemoveNoopOperators>()->apply(aggregate_rename));
    check(restored_agg&&restored_agg->child()==leaf&&restored_agg->grouping_expressions()==aggregate->grouping_expressions()&&restored_agg->aggregate_expressions()[0]->name()=="NEW"&&restored_agg->aggregate_expressions()[0]->expr_id()==alias->expr_id(),"Aggregate output names restored without altering grouping/child");
    auto leaf_rename=make<Project>(Project::ProjectList{a->with_name("A"),b,c},leaf);
    check(make<RemoveNoopOperators>()->apply(leaf_rename)==leaf_rename,"rename over non-Project/non-Aggregate child stays when names differ, including only case");
    auto reordered=make<Project>(Project::ProjectList{b,a,c},leaf);check(make<RemoveNoopOperators>()->apply(reordered)==reordered,"same names/ids in different positions are not sameOutput");
    auto reduced=make<Project>(Project::ProjectList{a,b},leaf);check(make<RemoveNoopOperators>()->apply(reduced)==reduced,"different output width is not no-op");
    auto fresh=attr("a");auto different_id=make<Project>(Project::ProjectList{fresh,b,c},leaf);check(make<RemoveNoopOperators>()->apply(different_id)==different_id,"display names alone do not prove same output identity");
    auto variable=make<NamedLambdaVariable>("variable",d::LogicalType::INTEGER,true);
    auto helper=schema_utils::restore_original_output_names({a,alias,variable},{"renamed_attr","renamed_alias","ignored"});
    check(helper.size()==3&&helper[0]->name()=="renamed_attr"&&helper[0]->expr_id()==a->expr_id()&&helper[1]->name()=="renamed_alias"&&helper[1]->expr_id()==alias->expr_id()&&helper[2]==variable,"SchemaUtils restores only Attribute/Alias, leaving other NamedExpression unchanged");
    check(schema_utils::restore_original_output_names({a,b},{"one"}).size()==1&&schema_utils::restore_original_output_names({a},{"one","two"}).size()==1&&schema_utils::restore_original_output_names({a},{}).empty(),"public helper preserves source zip truncation");
    auto variable_project=make<Project>(Project::ProjectList{variable},leaf);auto unrenamable=make<Project>(Project::ProjectList{variable->to_attribute()->with_name("different")},variable_project);
    check(make<RemoveNoopOperators>()->apply(unrenamable)==unrenamable,"failed name restoration does not drop parent projection");
    auto empty_leaf=make<OneRowRelation>();auto zero=make<Project>(Project::ProjectList{},empty_leaf);check(make<RemoveNoopOperators>()->apply(zero)==empty_leaf,"zero-column no-op retains the child's row-production node");
    auto stable=make<RemoveNoopOperators>()->apply(restored);check(stable->fast_equals(*restored),"computed projection remains stable after name restoration");
}
}

static int run_contract() {
try{lemo::execution::PlanningHeapHost heap;heap.invoke([](PlanningOwnerAccess &){run();});std::cout<<"RemoveNoopOperators source shapes and SchemaUtils naming contracts passed\n";}catch(const std::exception &e){ADD_FAILURE() <<e.what()<<'\n';return 1;}
    return 0;
}

TEST(CatalystRemoveNoopOperators, NoopPruningAndSchemaIdentity) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
