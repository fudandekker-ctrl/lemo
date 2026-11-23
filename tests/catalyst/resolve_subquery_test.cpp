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
#include "cspark/catalyst/analysis/resolve_subquery.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/analysis/resolve_references.hpp"
#include "cspark/catalyst/analysis/resolve_grouping_analytics.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/in_subquery.hpp"
#include "cspark/catalyst/expressions/lateral_subquery.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
class Session final:public SessionCatalog {
public:
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)override{}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f)override{f(s);}
};
class Plugin final:public CatalogPlugin {
public:void initialize(std::string,CaseInsensitiveStringMap)override{}std::string name()const override{return "spark_catalog";}
};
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
auto name(const std::string &s){return std::make_shared<UnresolvedAttribute>(std::vector<std::string>{s});}
auto aggregate(Expression::Children args){return std::make_shared<AggregateExpression>(std::make_shared<Function>(std::move(args)),AggregateMode::Complete,false);}
struct Fixture {
    std::shared_ptr<CatalogManager> manager=std::make_shared<CatalogManager>(std::make_shared<Plugin>(),std::make_shared<Session>());
    ColumnResolutionSettings settings{[](const auto &a,const auto &b){return a==b;},true};
    std::shared_ptr<AttributeReference> a=std::make_shared<AttributeReference>("a",duckdb::LogicalType::BOOLEAN,false);
    std::shared_ptr<AttributeReference> b=std::make_shared<AttributeReference>("b",duckdb::LogicalType::BOOLEAN,false);
    std::shared_ptr<LocalRelation> outer=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    std::shared_ptr<LocalRelation> inner=std::make_shared<LocalRelation>(LogicalPlan::Attributes{b});
    auto pending()const{return std::make_shared<Project>(Project::ProjectList{alias(name("a"),"x")},inner);}
};
// A scoped real RuleExecutor chain, not the incomplete default Analyzer.
class Host final:public RuleExecutor<LogicalPlan> {
public:
    explicit Host(Fixture &f):references_(std::make_shared<ResolveReferences>(f.manager,f.settings,nullptr,false)),
        subqueries_(std::make_shared<ResolveSubquery>([this](const Ptr &p){++calls;return execute(p);})){}
    mutable size_t calls=0;
    const auto &subqueries()const{return subqueries_;}
protected:
    std::string name()const override{return "SubqueryResolutionTestHost";}
    std::vector<Batch>batches()const override{return {Batch{"test references/subquery fixed point",fixed_point(20,true),{references_,subqueries_}}};}
private:
    const std::shared_ptr<const ResolveReferences>references_;
    const std::shared_ptr<const ResolveSubquery>subqueries_;
};
void recursive_resolution() {
    Fixture f;Host host(f);
    auto scalar=std::make_shared<ScalarSubquery>(f.pending());
    const auto output_alias=alias(scalar,"sub");
    auto p=std::make_shared<Project>(Project::ProjectList{output_alias},f.outer);
    const auto before=AnalysisContext::get();
    auto result=std::dynamic_pointer_cast<const Project>(host.execute(p));
    auto sub=std::dynamic_pointer_cast<const ScalarSubquery>(std::dynamic_pointer_cast<const Alias>(result->project_list()[0])->child());
    check(sub && sub->resolved() && sub->expr_id()==scalar->expr_id(),"recursive scalar resolved and preserves id");
    check(sub->outer_attrs().size()==1 && sub->outer_attrs()[0]==f.a && sub->references().contains(*f.a),"outer references exposed to pruning");
    auto inside=std::dynamic_pointer_cast<const Project>(sub->plan());
    check(std::dynamic_pointer_cast<const OuterReference>(std::dynamic_pointer_cast<const Alias>(inside->project_list()[0])->child())!=nullptr,"actual column helper binds outer reference");
    check(result->output()[0]->expr_id()==output_alias->expr_id() && AnalysisContext::get()==before,"outer output identity and context restored");
    const auto calls=host.calls;
    const auto repeated=host.execute(result);
    check(host.calls==calls,"resolved embedded plan does not rerun analyzer");
    check(repeated->fast_equals(*result),"scoped fixed point structurally stable");
    auto exists=std::make_shared<Exists>(f.pending());
    auto filtered=std::dynamic_pointer_cast<const Filter>(host.execute(std::make_shared<Filter>(exists,f.outer)));
    auto e=std::dynamic_pointer_cast<const Exists>(filtered->condition());
    check(e && e->resolved() && e->outer_attrs().size()==1,"EXISTS resolves recursively");
    auto query=std::make_shared<ListQuery>(f.pending(),Expression::Children{},ExprId::new_expr_id(),-1,Expression::Children{},nullptr,true);
    auto in=std::make_shared<InSubquery>(Expression::Children{f.a},query,true);
    auto in_filter=std::dynamic_pointer_cast<const Filter>(host.execute(std::make_shared<Filter>(in,f.outer)));
    auto in_out=std::dynamic_pointer_cast<const InSubquery>(in_filter->condition());
    check(in_out && in_out->query()->resolved() && in_out->query()->num_cols()==1 && in_out->query()->expr_id()==query->expr_id(),"IN list records output count and identity");
    check(in_out->legacy_in_subquery_nullability() && in_out->query()->legacy_in_subquery_nullability() && !in_out->native_binding(),"IN preserves configuration and invalidates native proof");
    auto join=std::make_shared<Join>(f.outer,f.inner,std::make_shared<Inner>(),std::make_shared<Exists>(f.pending()));
    auto joined=std::dynamic_pointer_cast<const Join>(host.execute(join));
    check(std::dynamic_pointer_cast<const Exists>(*joined->condition())->resolved(),"join condition host resolves subquery");
    auto lateral=std::make_shared<LateralSubquery>(f.pending());
    auto lateral_join=std::dynamic_pointer_cast<const LateralJoin>(host.execute(std::make_shared<LateralJoin>(f.outer,lateral,std::make_shared<Inner>(),std::nullopt)));
    check(lateral_join && lateral_join->right()->plan()->resolved() && lateral_join->right()->outer_attrs().size()==1,"lateral resolves from left before right resolved");
}
void guards_and_rebuild() {
    Fixture f;
    auto hint=std::make_shared<HintInfo>();hint->strategy=BROADCAST;
    auto original=std::make_shared<ScalarSubquery>(f.pending(),Expression::Children{f.a},ExprId::new_expr_id(),Expression::Children{f.b},hint,true,true);
    size_t calls=0;
    auto unchanged=std::make_shared<ResolveSubquery>([&](const LogicalPlan::Ptr &p){++calls;return p;});
    auto project=std::make_shared<Project>(Project::ProjectList{alias(original,"s")},f.outer);
    auto pending=std::dynamic_pointer_cast<const Project>(unchanged->apply(project));
    auto pending_sub=std::dynamic_pointer_cast<const ScalarSubquery>(std::dynamic_pointer_cast<const Alias>(pending->project_list()[0])->child());
    check(pending_sub->hint()==hint && pending_sub->join_cond().size()==1 && pending_sub->may_have_count_bug()==true && pending_sub->need_single_join()==true && pending_sub->outer_attrs()==original->outer_attrs(),"pending withNewPlan keeps all fields");
    ResolveSubquery complete([&](const auto &){++calls;return f.inner;});
    // RuleId caches belong to one rule configuration. Use an independent tree
    // when switching from the intentionally pending analyzer to a completing one.
    auto completing_sub=std::make_shared<ScalarSubquery>(f.pending(),Expression::Children{f.a},ExprId::new_expr_id(),Expression::Children{f.b},hint,true,true);
    auto completing_host=std::make_shared<Project>(Project::ProjectList{alias(completing_sub,"s")},f.outer);
    auto resolved=std::dynamic_pointer_cast<const Project>(complete.apply(completing_host));
    auto scalar=std::dynamic_pointer_cast<const ScalarSubquery>(std::dynamic_pointer_cast<const Alias>(resolved->project_list()[0])->child());
    check(scalar->expr_id()==completing_sub->expr_id() && !scalar->hint() && scalar->join_cond().empty() && !scalar->may_have_count_bug() && !scalar->need_single_join() && scalar->outer_attrs().empty(),"successful reconstruction resets source default fields");
    auto known=std::make_shared<ListQuery>(f.inner); // plan resolved, numCols still unknown
    auto in=std::make_shared<InSubquery>(Expression::Children{f.a},known);
    const auto old_calls=calls;
    auto normalized=std::dynamic_pointer_cast<const Filter>(complete.apply(std::make_shared<Filter>(in,f.outer)));
    check(calls>old_calls && std::dynamic_pointer_cast<const InSubquery>(normalized->condition())->query()->num_cols()==1,"ListQuery guard is expression resolved, not plan resolved");
    auto wait_values=std::make_shared<InSubquery>(Expression::Children{name("waiting")},known);
    auto wait=std::make_shared<Filter>(wait_values,f.outer);const auto count=calls;
    check(complete.apply(wait)==wait && calls==count,"IN values unresolved wait without callback");
    auto conflict=std::make_shared<Join>(f.outer,f.outer,std::make_shared<Inner>(),std::make_shared<Exists>(f.pending()));
    check(complete.apply(conflict)==conflict && calls==count,"duplicate join identities wait");
    auto analyzed=std::make_shared<Project>(Project::ProjectList{alias(original,"s")},f.outer);analyzed->set_analyzed();
    check(complete.apply(analyzed)==analyzed && calls==count,"analyzed host skipped");
    const auto context=AnalysisContext::get();
    auto failure_sub=std::make_shared<ScalarSubquery>(f.pending());
    auto failure_host=std::make_shared<Project>(Project::ProjectList{alias(failure_sub,"s")},f.outer);
    ResolveSubquery failing([&](const LogicalPlan::Ptr &)->LogicalPlan::Ptr{
        check(AnalysisContext::get()->values().outer_plan==failure_host,"callback receives owning host scope");
        check(AnalysisContext::get()->values().relation_cache==context->values().relation_cache,"recursive analysis shares relation cache");
        throw std::runtime_error("injected recursive analysis failure");
    });
    bool threw=false;try{failing.apply(failure_host);}catch(const std::runtime_error &e){threw=std::string(e.what())=="injected recursive analysis failure";}
    check(threw && AnalysisContext::get()==context,"callback failure propagates and restores AnalysisContext");
}
void outer_collection_and_having() {
    Fixture f;auto outer=std::make_shared<OuterReference>(f.a);
    auto all_outer=aggregate({outer,outer});
    const auto refs=SubExprUtils::get_outer_references(*all_outer);
    check(refs.size()==1 && std::dynamic_pointer_cast<const AggregateExpression>(refs[0]) && !SubExprUtils::contains_outer(*refs[0]),"outer-only aggregate collected whole with wrappers stripped");
    auto repeated=std::make_shared<Project>(Project::ProjectList{alias(outer,"x"),alias(outer,"y")},f.inner);
    check(SubExprUtils::get_outer_references(*repeated).size()==2,"outer collection preserves repetitions");
    auto mixed=aggregate({outer,f.b});
    bool rejected=false;try{SubExprUtils::get_outer_references(*mixed);}catch(const AnalysisException &e){rejected=e.condition=="UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.AGGREGATE_FUNCTION_MIXED_OUTER_LOCAL_REFERENCES" && e.parameters.at("function")==mixed->sql() && e.sql_state=="0A000";}
    check(rejected,"mixed outer/local aggregate rejects");
    Host host(f);
    auto aggs=std::make_shared<ResolveAggregateFunctions>(nullptr,false);
    ResolveGroupingAnalytics grouping(f.manager,f.settings,aggs,false,host.subqueries());
    auto plan=std::make_shared<Aggregate>(Expression::Children{std::make_shared<Cube>(BaseGroupingSets::Groups{{f.a}})},Aggregate::AggregateList{f.a},f.outer);
    auto scalar=std::make_shared<ScalarSubquery>(f.pending());
    auto having=std::make_shared<UnresolvedHaving>(std::make_shared<IsNotNull>(scalar),plan);
    auto out=std::dynamic_pointer_cast<const Filter>(grouping.apply(having));
    check(out && out->resolved() && std::dynamic_pointer_cast<const Aggregate>(out->child()),"real grouping HAVING calls ResolveSubquery through source fake Project");
    check(AnalysisContext::get()->values().outer_plan==nullptr,"HAVING recursion leaves no context leak");
}
}
int main(){try{recursive_resolution();guards_and_rebuild();outer_collection_and_having();std::cout<<"subquery resolution contracts passed\n";return 0;}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
