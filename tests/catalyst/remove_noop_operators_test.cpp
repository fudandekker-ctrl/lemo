#include "cspark/catalyst/optimizer/remove_noop_operators.hpp"
#include "cspark/catalyst/util/schema_utils.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/lambda_function.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;namespace d=duckdb;using Plan=LogicalPlan::Ptr;
void check(bool v,const char *message){if(!v)throw std::runtime_error(message);}
auto attr(const char *name){return std::make_shared<AttributeReference>(name,d::LogicalType::INTEGER);}
class Once final:public RuleExecutor<LogicalPlan>{
protected:
    std::string name()const override{return "RemoveNoopOperatorsSourceSuiteFixture";}
    std::vector<Batch>batches()const override{return {{"RemoveNoopOperators",once,{std::make_shared<RemoveNoopOperators>()}}};}
};
void run(){
    auto a=attr("a"),b=attr("b"),c=attr("c");auto leaf=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b,c});
    auto lower=std::make_shared<Project>(Project::ProjectList{a,b,c},leaf);auto upper=std::make_shared<Project>(Project::ProjectList{a,b,c},lower);
    check(Once().execute(upper)==leaf,"source Once removes continuous identity Projects in one upward pass");
    auto window=std::make_shared<Window>(Window::WindowExpressions{},Expression::Children{},SortOrder::Ordering{},leaf);
    auto outer_window=std::make_shared<Window>(Window::WindowExpressions{},Expression::Children{},SortOrder::Ordering{},window);
    check(Once().execute(outer_window)==leaf,"source Once removes continuous empty Windows in one upward pass");
    auto nonempty=std::make_shared<Window>(Window::WindowExpressions{std::make_shared<Alias>(b,"w")},Expression::Children{a},SortOrder::Ordering{},leaf);
    check(RemoveNoopOperators().apply(nonempty)==nonempty,"nonempty Window remains; metadata fixture does not claim a window kernel");
    auto computation=std::make_shared<Coalesce>(Expression::Children{a,std::make_shared<Literal>(d::Value::INTEGER(10))});
    auto alias=std::make_shared<Alias>(computation,"old",ExprId::new_expr_id(),std::vector<std::string>{"q"},MetadataBuilder().put("keep",true).build(),std::vector<std::string>{"ignored"});
    AliasProjectionOptions options;options.candidate_limit=7;
    auto calculated=std::make_shared<Project>(Project::ProjectList{alias},leaf,options);
    auto desired=alias->to_attribute()->with_name("NEW");auto rename=std::make_shared<Project>(Project::ProjectList{desired},calculated);
    auto restored=std::dynamic_pointer_cast<const Project>(Once().execute(rename));auto restored_alias=std::dynamic_pointer_cast<const Alias>(restored->project_list()[0]);
    check(restored->child()==leaf&&restored_alias->name()=="NEW"&&restored_alias->expr_id()==alias->expr_id()&&restored_alias->child()==computation,"SPARK-36353 pushes required name into child Project while retaining computation identity");
    check(restored_alias->qualifier()==alias->qualifier()&&restored_alias->explicit_metadata()==alias->explicit_metadata()&&restored_alias->non_inheritable_metadata_keys()==alias->non_inheritable_metadata_keys()&&restored->projection_options().candidate_limit==7,"name restore preserves Alias fields and Project query configuration");
    auto aggregate=std::make_shared<Aggregate>(Expression::Children{a},Aggregate::AggregateList{alias},leaf);
    auto aggregate_rename=std::make_shared<Project>(Project::ProjectList{desired},aggregate);
    auto restored_agg=std::dynamic_pointer_cast<const Aggregate>(RemoveNoopOperators().apply(aggregate_rename));
    check(restored_agg&&restored_agg->child()==leaf&&restored_agg->grouping_expressions()==aggregate->grouping_expressions()&&restored_agg->aggregate_expressions()[0]->name()=="NEW"&&restored_agg->aggregate_expressions()[0]->expr_id()==alias->expr_id(),"Aggregate output names restored without altering grouping/child");
    auto leaf_rename=std::make_shared<Project>(Project::ProjectList{a->with_name("A"),b,c},leaf);
    check(RemoveNoopOperators().apply(leaf_rename)==leaf_rename,"rename over non-Project/non-Aggregate child stays when names differ, including only case");
    auto reordered=std::make_shared<Project>(Project::ProjectList{b,a,c},leaf);check(RemoveNoopOperators().apply(reordered)==reordered,"same names/ids in different positions are not sameOutput");
    auto reduced=std::make_shared<Project>(Project::ProjectList{a,b},leaf);check(RemoveNoopOperators().apply(reduced)==reduced,"different output width is not no-op");
    auto fresh=attr("a");auto different_id=std::make_shared<Project>(Project::ProjectList{fresh,b,c},leaf);check(RemoveNoopOperators().apply(different_id)==different_id,"display names alone do not prove same output identity");
    auto variable=std::make_shared<NamedLambdaVariable>("variable",d::LogicalType::INTEGER,true);
    auto helper=schema_utils::restore_original_output_names({a,alias,variable},{"renamed_attr","renamed_alias","ignored"});
    check(helper.size()==3&&helper[0]->name()=="renamed_attr"&&helper[0]->expr_id()==a->expr_id()&&helper[1]->name()=="renamed_alias"&&helper[1]->expr_id()==alias->expr_id()&&helper[2]==variable,"SchemaUtils restores only Attribute/Alias, leaving other NamedExpression unchanged");
    check(schema_utils::restore_original_output_names({a,b},{"one"}).size()==1&&schema_utils::restore_original_output_names({a},{"one","two"}).size()==1&&schema_utils::restore_original_output_names({a},{}).empty(),"public helper preserves source zip truncation");
    auto variable_project=std::make_shared<Project>(Project::ProjectList{variable},leaf);auto unrenamable=std::make_shared<Project>(Project::ProjectList{variable->to_attribute()->with_name("different")},variable_project);
    check(RemoveNoopOperators().apply(unrenamable)==unrenamable,"failed name restoration does not drop parent projection");
    auto empty_leaf=std::make_shared<OneRowRelation>();auto zero=std::make_shared<Project>(Project::ProjectList{},empty_leaf);check(RemoveNoopOperators().apply(zero)==empty_leaf,"zero-column no-op retains the child's row-production node");
    auto stable=RemoveNoopOperators().apply(restored);check(stable->fast_equals(*restored),"computed projection remains stable after name restoration");
}
}
int main(){try{run();std::cout<<"RemoveNoopOperators source shapes and SchemaUtils naming contracts passed\n";}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
