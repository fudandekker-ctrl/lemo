#include "gtest_runner.hpp"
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
#include "lemo/catalyst/analysis/resolve_subquery_column_aliases.hpp"
#include "lemo/catalyst/analysis/unresolved_subquery_column_aliases.hpp"
#include "lemo/catalyst/analysis/update_outer_references.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
class Function final:public AggregateFunction {
    struct GCArgs{PreparedOrigin origin;std::tuple<std::vector<cppgc::Member<const Expression>>> fields;};friend struct lemo::catalyst::NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children children){auto origin=capture_origin();return {std::move(origin),{FieldCodec<Children>::store(access,std::move(children))}};}
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{AggregateFunction::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children()const override{return member_view(fields_.get<0>());}
    duckdb::LogicalType data_type()const override{return duckdb::LogicalType::BOOLEAN;}
    bool nullable()const override{return true;}
    duckdb::LogicalType agg_buffer_schema()const override{throw std::logic_error("analysis requested state");}
    BufferAttributes agg_buffer_attributes()const override{throw std::logic_error("analysis requested state");}
    BufferAttributes input_agg_buffer_attributes()const override{throw std::logic_error("analysis requested state");}
    std::string node_name()const override{return "MetadataAggregateFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children children)const override{return make_node<Function>(std::move(children));}
private:PlanningFields<std::vector<cppgc::Member<const Expression>>> fields_;
};



auto alias(Expression::Ptr e,const std::string &name){return make_node<Alias>(std::move(e),name);}
auto aggregate(Expression::Ptr e){return make_node<AggregateExpression>(make_node<Function>(Expression::Children{e}),AggregateMode::Complete,false);}
void column_aliases() {
    auto rule=make_node<ResolveSubqueryColumnAliases>();
    auto a=make_node<AttributeReference>("a",duckdb::LogicalType::INTEGER,false);
    auto b=make_node<AttributeReference>("b",duckdb::LogicalType::VARCHAR,true);
    auto data=make_node<LocalRelation>(LogicalPlan::Attributes{a,b});
    auto pending=make_node<UnresolvedSubqueryColumnAliases>(std::vector<std::string>{"x","y"},data);
    check(!pending->resolved() && pending->output().empty() && pending->expressions().empty() && pending->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_SUBQUERY_COLUMN_ALIAS),"permanent unresolved descriptor");
    auto copied=CurrentAccess::get().cast<const UnresolvedSubqueryColumnAliases>(pending->clone());
    check(copied && copied->output_column_names()==pending->output_column_names() && copied->fast_equals(*pending) && copied->hash_code()==pending->hash_code(),"descriptor copy and identity");
    const TreeNodeTag<int> tag{"subquery_alias_test"};pending->set_tag_value(tag,11);
    auto project=CurrentAccess::get().cast<const Project>(rule->apply(pending));
    check(project && project->child()==data && project->resolved() && project->get_tag_value(tag)==11,"renaming projection and tag transfer");
    auto output=project->output();
    check(output.at(0)->name()=="x" && output.at(1)->name()=="y" && output.at(0)->expr_id()!=a->expr_id() && output.at(1)->expr_id()!=b->expr_id(),"ordered fresh aliases");
    check(output.at(0)->data_type()==a->data_type() && !output.at(0)->nullable() && output.at(1)->nullable(),"native type and nullability preserved");
    check(CurrentAccess::get().cast<const Alias>(project->project_list()[0])->child()==a && project->missing_input().empty(),"alias reads original output");
    check(rule->apply(project)==project,"descriptor eliminated once");
    auto duplicate=make_node<UnresolvedSubqueryColumnAliases>(std::vector<std::string>{"same","same"},data);
    auto dup=rule->apply(duplicate)->output();check(dup.size()==2 && dup[0]->expr_id()!=dup[1]->expr_id(),"duplicate names keep two identities");
    auto empty_data=make_node<LocalRelation>(LogicalPlan::Attributes{});
    check(CurrentAccess::get().cast<const Project>(rule->apply(make_node<UnresolvedSubqueryColumnAliases>(std::vector<std::string>{},empty_data)))->project_list().empty(),"zero output zero aliases");
    for(const auto &names:std::vector<std::vector<std::string>>{{"short"},{"too","many","names"}}) {
        Origin origin;origin.line=17;
        auto wrong=CurrentOrigin::with_origin(origin,[&]{return make_node<UnresolvedSubqueryColumnAliases>(names,data);});
        bool rejected=false;try{rule->apply(wrong);}catch(const AnalysisException &e){rejected=e.condition=="ASSIGNMENT_ARITY_MISMATCH" && e.sql_state=="42802" && e.parameters.at("numExpr")==std::to_string(names.size()) && e.parameters.at("numTarget")=="2" && e.origin.line==origin.line;}
        check(rejected,"arity mismatch carries source origin and parameters");
    }
    auto unresolved=make_node<Project>(Project::ProjectList{alias(make_node<UnresolvedAttribute>(std::vector<std::string>{"waiting"}),"p")},data);
    auto wait=make_node<UnresolvedSubqueryColumnAliases>(std::vector<std::string>{"x"},unresolved);check(rule->apply(wait)==wait,"wait for child resolution");
    auto analyzed=make_node<UnresolvedSubqueryColumnAliases>(std::vector<std::string>{"x","y"},data);analyzed->set_analyzed();check(rule->apply(analyzed)==analyzed,"analyzed wrapper skipped");
}
struct Fixture {
    PlanningBorrow<const AttributeReference> a=make_node<AttributeReference>("a",duckdb::LogicalType::BOOLEAN,false);
    PlanningBorrow<const AttributeReference> b=make_node<AttributeReference>("b",duckdb::LogicalType::BOOLEAN,false);
    PlanningBorrow<const LocalRelation> data=make_node<LocalRelation>(LogicalPlan::Attributes{a});
    PlanningBorrow<const LocalRelation> inner=make_node<LocalRelation>(LogicalPlan::Attributes{b});
};
void aggregate_reference_update() {
    Fixture f;auto rule=make_node<UpdateOuterReferences>();
    auto function=aggregate(f.a);auto selected=alias(function,"agg");auto second=alias(function,"second");
    auto outer=make_node<Aggregate>(Expression::Children{},Aggregate::AggregateList{selected,second},f.data);
    auto original=aggregate(make_node<OuterReference>(f.a));
    auto inner_filter=make_node<Filter>(make_node<IsNotNull>(original),f.inner);
    auto hint=std::make_shared<HintInfo>();hint->strategy=BROADCAST;
    auto subquery=make_node<Exists>(inner_filter,Expression::Children{selected->to_attribute()},ExprId::new_expr_id(),Expression::Children{},hint);
    check(subquery->hint()!=hint && subquery->hint() && *subquery->hint()==HintInfo{BROADCAST} && subquery->hint()==subquery->hint(),"native hint snapshot retains complete value and stable internal payload");
    auto filter=make_node<Filter>(subquery,outer);
    check(filter->resolved(),"aggregate reference fixture is resolved");
    auto result=CurrentAccess::get().cast<const Filter>(rule->apply(filter));
    auto exists=CurrentAccess::get().cast<const Exists>(result->condition());
    auto rewritten=CurrentAccess::get().cast<const Filter>(exists->plan());
    auto predicate=CurrentAccess::get().cast<const IsNotNull>(rewritten->condition());
    auto reference=CurrentAccess::get().cast<const OuterReference>(predicate->child());
    check(reference && reference->expr_id()==selected->expr_id(),"outer aggregate becomes output slot and first semantic alias wins");
    check(exists->expr_id()==subquery->expr_id() && exists->outer_attrs()==subquery->outer_attrs() && exists->hint()==subquery->hint() && result->child()==outer,"withNewPlan preserves correlation fields and outer plan");
    check(reference->data_type()==function->data_type() && rule->apply(result)->fast_equals(*result),"rewritten output type and stability");
    auto no_match=make_node<OuterReference>(f.b);
    auto other=make_node<Exists>(make_node<Filter>(make_node<IsNotNull>(no_match),f.inner),Expression::Children{f.b});
    auto unmatched=make_node<Filter>(other,outer);check(rule->apply(unmatched)->fast_equals(*unmatched),"unmatched references unchanged");
    auto noncorrelated=make_node<Exists>(f.inner);
    auto no_outer=make_node<Filter>(noncorrelated,outer);check(rule->apply(no_outer)==no_outer,"empty subquery children skip");
    auto missing=make_node<UnresolvedAttribute>(std::vector<std::string>{"missing"});
    auto unresolved=make_node<Filter>(missing,outer);check(rule->apply(unresolved)==unresolved,"unresolved Filter waits");
    auto analyzed_plan=make_node<Filter>(subquery,outer);analyzed_plan->set_analyzed();check(rule->apply(analyzed_plan)==analyzed_plan,"analyzed host skipped");
}
void whole_expression_matching() {
    Fixture f;auto rule=make_node<UpdateOuterReferences>();
    auto compound=make_node<IsNotNull>(f.a);auto selected=alias(compound,"computed");
    auto outer=make_node<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{selected},f.data);
    auto original=make_node<IsNotNull>(make_node<OuterReference>(f.a));
    auto subquery=make_node<Exists>(make_node<Filter>(original,f.inner),Expression::Children{selected->to_attribute()});
    auto out=CurrentAccess::get().cast<const Filter>(rule->apply(make_node<Filter>(subquery,outer)));
    auto inner=CurrentAccess::get().cast<const Filter>(CurrentAccess::get().cast<const Exists>(out->condition())->plan());
    auto reference=CurrentAccess::get().cast<const OuterReference>(inner->condition());
    check(reference && reference->expr_id()==selected->expr_id(),"source matches whole outer-containing expression before children");
}
}

TEST(CatalystSubqueryOutputs, ColumnAliases) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { column_aliases(); });
}

TEST(CatalystSubqueryOutputs, AggregateReferenceUpdate) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { aggregate_reference_update(); });
}

TEST(CatalystSubqueryOutputs, WholeExpressionMatching) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { whole_expression_matching(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
