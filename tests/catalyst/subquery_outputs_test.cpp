/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/catalyst/analysis/resolve_subquery_column_aliases.hpp"
#include "cspark/catalyst/analysis/unresolved_subquery_column_aliases.hpp"
#include "cspark/catalyst/analysis/update_outer_references.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
class Function final:public AggregateFunction {
public:
    explicit Function(Children args):children_(std::move(args)){}
    const Children &children()const override{return children_;}
    duckdb::LogicalType data_type()const override{return duckdb::LogicalType::BOOLEAN;}
    bool nullable()const override{return true;}
    duckdb::LogicalType agg_buffer_schema()const override{throw std::logic_error("analysis requested state");}
    BufferAttributes agg_buffer_attributes()const override{throw std::logic_error("analysis requested state");}
    BufferAttributes input_agg_buffer_attributes()const override{throw std::logic_error("analysis requested state");}
    std::string node_name()const override{return "MetadataAggregateFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children children)const override{return std::make_shared<Function>(std::move(children));}
private:const Children children_;
};



auto alias(Expression::Ptr e,const std::string &name){return std::make_shared<Alias>(std::move(e),name);}
auto aggregate(Expression::Ptr e){return std::make_shared<AggregateExpression>(std::make_shared<Function>(Expression::Children{e}),AggregateMode::Complete,false);}
void column_aliases() {
    ResolveSubqueryColumnAliases rule;
    auto a=std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER,false);
    auto b=std::make_shared<AttributeReference>("b",duckdb::LogicalType::VARCHAR,true);
    auto data=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
    auto pending=std::make_shared<UnresolvedSubqueryColumnAliases>(std::vector<std::string>{"x","y"},data);
    check(!pending->resolved() && pending->output().empty() && pending->expressions().empty() && pending->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_SUBQUERY_COLUMN_ALIAS),"permanent unresolved descriptor");
    auto copied=std::dynamic_pointer_cast<const UnresolvedSubqueryColumnAliases>(pending->clone());
    check(copied && copied->output_column_names()==pending->output_column_names() && copied->fast_equals(*pending) && copied->hash_code()==pending->hash_code(),"descriptor copy and identity");
    const TreeNodeTag<int> tag{"subquery_alias_test"};pending->set_tag_value(tag,11);
    auto project=std::dynamic_pointer_cast<const Project>(rule.apply(pending));
    check(project && project->child()==data && project->resolved() && project->get_tag_value(tag)==11,"renaming projection and tag transfer");
    auto output=project->output();
    check(output[0]->name()=="x" && output[1]->name()=="y" && output[0]->expr_id()!=a->expr_id() && output[1]->expr_id()!=b->expr_id(),"ordered fresh aliases");
    check(output[0]->data_type()==a->data_type() && !output[0]->nullable() && output[1]->nullable(),"native type and nullability preserved");
    check(std::dynamic_pointer_cast<const Alias>(project->project_list()[0])->child()==a && project->missing_input().empty(),"alias reads original output");
    check(rule.apply(project)==project,"descriptor eliminated once");
    auto duplicate=std::make_shared<UnresolvedSubqueryColumnAliases>(std::vector<std::string>{"same","same"},data);
    auto dup=rule.apply(duplicate)->output();check(dup.size()==2 && dup[0]->expr_id()!=dup[1]->expr_id(),"duplicate names keep two identities");
    auto empty_data=std::make_shared<LocalRelation>(LogicalPlan::Attributes{});
    check(std::dynamic_pointer_cast<const Project>(rule.apply(std::make_shared<UnresolvedSubqueryColumnAliases>(std::vector<std::string>{},empty_data)))->project_list().empty(),"zero output zero aliases");
    for(const auto &names:std::vector<std::vector<std::string>>{{"short"},{"too","many","names"}}) {
        Origin origin;origin.line=17;
        auto wrong=CurrentOrigin::with_origin(origin,[&]{return std::make_shared<UnresolvedSubqueryColumnAliases>(names,data);});
        bool rejected=false;try{rule.apply(wrong);}catch(const AnalysisException &e){rejected=e.condition=="ASSIGNMENT_ARITY_MISMATCH" && e.sql_state=="42802" && e.parameters.at("numExpr")==std::to_string(names.size()) && e.parameters.at("numTarget")=="2" && e.origin.line==origin.line;}
        check(rejected,"arity mismatch carries source origin and parameters");
    }
    auto unresolved=std::make_shared<Project>(Project::ProjectList{alias(std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"waiting"}),"p")},data);
    auto wait=std::make_shared<UnresolvedSubqueryColumnAliases>(std::vector<std::string>{"x"},unresolved);check(rule.apply(wait)==wait,"wait for child resolution");
    auto analyzed=std::make_shared<UnresolvedSubqueryColumnAliases>(std::vector<std::string>{"x","y"},data);analyzed->set_analyzed();check(rule.apply(analyzed)==analyzed,"analyzed wrapper skipped");
}
struct Fixture {
    std::shared_ptr<AttributeReference> a=std::make_shared<AttributeReference>("a",duckdb::LogicalType::BOOLEAN,false);
    std::shared_ptr<AttributeReference> b=std::make_shared<AttributeReference>("b",duckdb::LogicalType::BOOLEAN,false);
    std::shared_ptr<LocalRelation> data=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    std::shared_ptr<LocalRelation> inner=std::make_shared<LocalRelation>(LogicalPlan::Attributes{b});
};
void aggregate_reference_update() {
    Fixture f;UpdateOuterReferences rule;
    auto function=aggregate(f.a);auto selected=alias(function,"agg");auto second=alias(function,"second");
    auto outer=std::make_shared<Aggregate>(Expression::Children{},Aggregate::AggregateList{selected,second},f.data);
    auto original=aggregate(std::make_shared<OuterReference>(f.a));
    auto inner_filter=std::make_shared<Filter>(std::make_shared<IsNotNull>(original),f.inner);
    auto hint=std::make_shared<HintInfo>();hint->strategy=BROADCAST;
    auto subquery=std::make_shared<Exists>(inner_filter,Expression::Children{selected->to_attribute()},ExprId::new_expr_id(),Expression::Children{},hint);
    auto filter=std::make_shared<Filter>(subquery,outer);
    check(filter->resolved(),"aggregate reference fixture is resolved");
    auto result=std::dynamic_pointer_cast<const Filter>(rule.apply(filter));
    auto exists=std::dynamic_pointer_cast<const Exists>(result->condition());
    auto rewritten=std::dynamic_pointer_cast<const Filter>(exists->plan());
    auto predicate=std::dynamic_pointer_cast<const IsNotNull>(rewritten->condition());
    auto reference=std::dynamic_pointer_cast<const OuterReference>(predicate->child());
    check(reference && reference->expr_id()==selected->expr_id(),"outer aggregate becomes output slot and first semantic alias wins");
    check(exists->expr_id()==subquery->expr_id() && exists->outer_attrs()==subquery->outer_attrs() && exists->hint()==hint && result->child()==outer,"withNewPlan preserves correlation fields and outer plan");
    check(reference->data_type()==function->data_type() && rule.apply(result)->fast_equals(*result),"rewritten output type and stability");
    auto no_match=std::make_shared<OuterReference>(f.b);
    auto other=std::make_shared<Exists>(std::make_shared<Filter>(std::make_shared<IsNotNull>(no_match),f.inner),Expression::Children{f.b});
    auto unmatched=std::make_shared<Filter>(other,outer);check(rule.apply(unmatched)->fast_equals(*unmatched),"unmatched references unchanged");
    auto noncorrelated=std::make_shared<Exists>(f.inner);
    auto no_outer=std::make_shared<Filter>(noncorrelated,outer);check(rule.apply(no_outer)==no_outer,"empty subquery children skip");
    auto missing=std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"missing"});
    auto unresolved=std::make_shared<Filter>(missing,outer);check(rule.apply(unresolved)==unresolved,"unresolved Filter waits");
    auto analyzed_plan=std::make_shared<Filter>(subquery,outer);analyzed_plan->set_analyzed();check(rule.apply(analyzed_plan)==analyzed_plan,"analyzed host skipped");
}
void whole_expression_matching() {
    Fixture f;UpdateOuterReferences rule;
    auto compound=std::make_shared<IsNotNull>(f.a);auto selected=alias(compound,"computed");
    auto outer=std::make_shared<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{selected},f.data);
    auto original=std::make_shared<IsNotNull>(std::make_shared<OuterReference>(f.a));
    auto subquery=std::make_shared<Exists>(std::make_shared<Filter>(original,f.inner),Expression::Children{selected->to_attribute()});
    auto out=std::dynamic_pointer_cast<const Filter>(rule.apply(std::make_shared<Filter>(subquery,outer)));
    auto inner=std::dynamic_pointer_cast<const Filter>(std::dynamic_pointer_cast<const Exists>(out->condition())->plan());
    auto reference=std::dynamic_pointer_cast<const OuterReference>(inner->condition());
    check(reference && reference->expr_id()==selected->expr_id(),"source matches whole outer-containing expression before children");
}
}
int main(){try{column_aliases();aggregate_reference_update();whole_expression_matching();std::cout<<"subquery output contracts passed\n";return 0;}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
