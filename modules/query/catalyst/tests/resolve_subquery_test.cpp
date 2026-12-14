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
#include "lemo/catalyst/analysis/resolve_subquery.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/analysis/resolve_references.hpp"
#include "lemo/catalyst/analysis/resolve_grouping_analytics.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
class Session final : public SessionCatalog {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Session>;static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access)};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)){}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f)const override{f(s);}
};
class Plugin final : public CatalogPlugin {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Plugin>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&)noexcept:CatalogPlugin(access){}
    void initialize(std::string,CaseInsensitiveStringMap)const override{}
    std::string name()const override{return "spark_catalog";}
};
ColumnResolutionSettings exact_settings(){auto access=CurrentAccess::get();return {PlanningClosure<bool(const std::string &,const std::string &)>::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;}),true};}
class Function final : public AggregateFunction {
    struct GCArgs{PreparedOrigin origin;std::tuple<std::vector<cppgc::Member<const Expression>>> fields;};friend struct lemo::catalyst::NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children args){auto origin=capture_origin();return {std::move(origin),{FieldCodec<Children>::store(access,std::move(args))}};}
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{AggregateFunction::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children()const override{return this->member_view(fields_.get<0>());}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    bool nullable() const override { return true; }
    duckdb::LogicalType agg_buffer_schema() const override { throw std::logic_error("analysis requested state"); }
    BufferAttributes agg_buffer_attributes() const override { throw std::logic_error("analysis requested state"); }
    BufferAttributes input_agg_buffer_attributes() const override { throw std::logic_error("analysis requested state"); }
    std::string node_name() const override { return "MetadataAggregateFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children args) const override { return make_node<Function>(std::move(args)); }
private:
    PlanningFields<std::vector<cppgc::Member<const Expression>>> fields_;
};


class Counter final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int> fields;};friend struct lemo::catalyst::NodeFactory<Counter>;static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:Counter(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}void increment()const{++fields_.get<0>();}int value()const{return fields_.get<0>();}
private:mutable PlanningFields<int> fields_;
};
auto alias(Expression::Ptr e,const std::string &name){return make_node<Alias>(std::move(e),name);}
auto name(const std::string &s){return make_node<UnresolvedAttribute>(std::vector<std::string>{s});}
auto aggregate(Expression::Children args){return make_node<AggregateExpression>(make_node<Function>(std::move(args)),AggregateMode::Complete,false);}
struct Fixture {
    PlanningBorrow<const CatalogManager> manager=make_node<CatalogManager>(make_node<Plugin>(),make_node<Session>());
    ColumnResolutionSettings settings=exact_settings();
    PlanningBorrow<const AttributeReference> a=make_node<AttributeReference>("a",duckdb::LogicalType::BOOLEAN,false);
    PlanningBorrow<const AttributeReference> b=make_node<AttributeReference>("b",duckdb::LogicalType::BOOLEAN,false);
    PlanningBorrow<const LocalRelation> outer=make_node<LocalRelation>(LogicalPlan::Attributes{a});
    PlanningBorrow<const LocalRelation> inner=make_node<LocalRelation>(LogicalPlan::Attributes{b});
    auto pending()const{return make_node<Project>(Project::ProjectList{alias(name("a"),"x")},inner);}
};
// A scoped real RuleExecutor chain, not the incomplete default Analyzer.
class Host final:public RuleExecutor<LogicalPlan> {
    struct ConstructionToken{};
    struct GCArgs{std::tuple<cppgc::Member<const ResolveReferences>,cppgc::Member<const ResolveSubquery>,size_t> fields;};friend struct lemo::catalyst::NodeFactory<Host>;
    static GCArgs prepare(PlanningOwnerAccess &access,ConstructionToken,Fixture &f){auto references=make_node<ResolveReferences>(f.manager,f.settings,PlanningBorrow<const CollationRulesRunner>{},false);return {{access.member(references),cppgc::Member<const ResolveSubquery>{},0}};}
public:
    Host(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
    static PlanningBorrow<const Host> create(Fixture &f){
        auto access=CurrentAccess::get();auto host=NodeFactory<Host>::make(access,ConstructionToken{},f);
        auto execute=ResolveSubquery::ExecuteSameContext::make(access,host,[](PlanningOwnerAccess &,const PlanningBorrow<const Host> &captured,const Ptr &p)->Ptr{++captured->fields_.get<2>();return captured->execute(p);});
        auto subqueries=NodeFactory<ResolveSubquery>::make(access,std::move(execute));
        host->fields_.get<1>()=access.member(subqueries);
        return host;
    }
    size_t calls()const{return fields_.get<2>();}
    PlanningBorrow<const ResolveSubquery> subqueries()const{auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
protected:
    std::string name()const override{return "SubqueryResolutionTestHost";}
    std::vector<Batch>batches()const override{auto access=CurrentAccess::get();return {Batch{"test references/subquery fixed point",fixed_point(20,true),{access.local(fields_.get<0>()),subqueries()}}};}
private:mutable PlanningFields<cppgc::Member<const ResolveReferences>,cppgc::Member<const ResolveSubquery>,size_t> fields_;
};
void recursive_resolution() {
    Fixture f;auto host=Host::create(f);
    check(host->subqueries() && host->subqueries()==host->subqueries(),"private Host create publishes a complete stable cached rule");
    auto scalar=make_node<ScalarSubquery>(f.pending());
    const auto output_alias=alias(scalar,"sub");
    auto p=make_node<Project>(Project::ProjectList{output_alias},f.outer);
    const auto before=AnalysisContext::get();
    auto result=CurrentAccess::get().cast<const Project>(host->execute(p));
    auto sub=CurrentAccess::get().cast<const ScalarSubquery>(CurrentAccess::get().cast<const Alias>(result->project_list()[0])->child());
    check(sub && sub->resolved() && sub->expr_id()==scalar->expr_id(),"recursive scalar resolved and preserves id");
    check(sub->outer_attrs().size()==1 && sub->outer_attrs()[0]==f.a && sub->references().contains(*f.a),"outer references exposed to pruning");
    auto inside=CurrentAccess::get().cast<const Project>(sub->plan());
    check(CurrentAccess::get().cast<const OuterReference>(CurrentAccess::get().cast<const Alias>(inside->project_list()[0])->child())!=nullptr,"actual column helper binds outer reference");
    check(result->output().at(0)->expr_id()==output_alias->expr_id() && AnalysisContext::get()==before,"outer output identity and context restored");
    const auto calls=host->calls();
    const auto repeated=host->execute(result);
    check(host->calls()==calls,"resolved embedded plan does not rerun analyzer");
    check(repeated->fast_equals(*result),"scoped fixed point structurally stable");
    auto exists=make_node<Exists>(f.pending());
    auto filtered=CurrentAccess::get().cast<const Filter>(host->execute(make_node<Filter>(exists,f.outer)));
    auto e=CurrentAccess::get().cast<const Exists>(filtered->condition());
    check(e && e->resolved() && e->outer_attrs().size()==1,"EXISTS resolves recursively");
    auto query=make_node<ListQuery>(f.pending(),Expression::Children{},ExprId::new_expr_id(),-1,Expression::Children{},nullptr,true);
    auto in=make_node<InSubquery>(Expression::Children{f.a},query,true);
    auto in_filter=CurrentAccess::get().cast<const Filter>(host->execute(make_node<Filter>(in,f.outer)));
    auto in_out=CurrentAccess::get().cast<const InSubquery>(in_filter->condition());
    check(in_out && in_out->query()->resolved() && in_out->query()->num_cols()==1 && in_out->query()->expr_id()==query->expr_id(),"IN list records output count and identity");
    check(in_out->legacy_in_subquery_nullability() && in_out->query()->legacy_in_subquery_nullability() && !in_out->native_binding(),"IN preserves configuration and invalidates native proof");
    auto join=make_node<Join>(f.outer,f.inner,make_node<Inner>(),make_node<Exists>(f.pending()));
    auto joined=CurrentAccess::get().cast<const Join>(host->execute(join));
    check(CurrentAccess::get().cast<const Exists>(joined->condition().value())->resolved(),"join condition host resolves subquery");
    auto lateral=make_node<LateralSubquery>(f.pending());
    auto lateral_join=CurrentAccess::get().cast<const LateralJoin>(host->execute(make_node<LateralJoin>(f.outer,lateral,make_node<Inner>(),std::nullopt)));
    check(lateral_join && lateral_join->right()->plan()->resolved() && lateral_join->right()->outer_attrs().size()==1,"lateral resolves from left before right resolved");
}
void guards_and_rebuild() {
    Fixture f;
    auto hint=std::make_shared<HintInfo>();hint->strategy=BROADCAST;
    auto original=make_node<ScalarSubquery>(f.pending(),Expression::Children{f.a},ExprId::new_expr_id(),Expression::Children{f.b},hint,true,true);
    auto calls=make_node<Counter>();auto access=CurrentAccess::get();
    auto unchanged=make_node<ResolveSubquery>(ResolveSubquery::ExecuteSameContext::make(access,calls,[](PlanningOwnerAccess &,const PlanningBorrow<const Counter> &captured,const LogicalPlan::Ptr &p)->LogicalPlan::Ptr{captured->increment();return p;}));
    check(original->hint()!=hint && original->hint() && *original->hint()==HintInfo{BROADCAST} && original->hint()==original->hint(),"native hint snapshot retains complete value and stable internal payload");
    auto project=make_node<Project>(Project::ProjectList{alias(original,"s")},f.outer);
    auto pending=CurrentAccess::get().cast<const Project>(unchanged->apply(project));
    auto pending_sub=CurrentAccess::get().cast<const ScalarSubquery>(CurrentAccess::get().cast<const Alias>(pending->project_list()[0])->child());
    check(pending_sub->hint()==original->hint() && pending_sub->join_cond().size()==1 && pending_sub->may_have_count_bug()==true && pending_sub->need_single_join()==true && pending_sub->outer_attrs()==original->outer_attrs(),"pending withNewPlan keeps all fields");
    auto complete=make_node<ResolveSubquery>(ResolveSubquery::ExecuteSameContext::make(access,std::tuple{calls,f.inner},[](PlanningOwnerAccess &,const std::tuple<PlanningBorrow<const Counter>,PlanningBorrow<const LocalRelation>> &captured,const LogicalPlan::Ptr &)->LogicalPlan::Ptr{std::get<0>(captured)->increment();return std::get<1>(captured);}));
    // RuleId caches belong to one rule configuration. Use an independent tree
    // when switching from the intentionally pending analyzer to a completing one.
    auto completing_sub=make_node<ScalarSubquery>(f.pending(),Expression::Children{f.a},ExprId::new_expr_id(),Expression::Children{f.b},hint,true,true);
    auto completing_host=make_node<Project>(Project::ProjectList{alias(completing_sub,"s")},f.outer);
    auto resolved=CurrentAccess::get().cast<const Project>(complete->apply(completing_host));
    auto scalar=CurrentAccess::get().cast<const ScalarSubquery>(CurrentAccess::get().cast<const Alias>(resolved->project_list()[0])->child());
    check(scalar->expr_id()==completing_sub->expr_id() && !scalar->hint() && scalar->join_cond().empty() && !scalar->may_have_count_bug() && !scalar->need_single_join() && scalar->outer_attrs().empty(),"successful reconstruction resets source default fields");
    auto known=make_node<ListQuery>(f.inner); // plan resolved, numCols still unknown
    auto in=make_node<InSubquery>(Expression::Children{f.a},known);
    const auto old_calls=calls->value();
    auto normalized=CurrentAccess::get().cast<const Filter>(complete->apply(make_node<Filter>(in,f.outer)));
    check(calls->value()>old_calls && CurrentAccess::get().cast<const InSubquery>(normalized->condition())->query()->num_cols()==1,"ListQuery guard is expression resolved, not plan resolved");
    auto wait_values=make_node<InSubquery>(Expression::Children{name("waiting")},known);
    auto wait=make_node<Filter>(wait_values,f.outer);const auto count=calls->value();
    check(complete->apply(wait)==wait && calls->value()==count,"IN values unresolved wait without callback");
    auto conflict=make_node<Join>(f.outer,f.outer,make_node<Inner>(),make_node<Exists>(f.pending()));
    check(complete->apply(conflict)==conflict && calls->value()==count,"duplicate join identities wait");
    auto analyzed=make_node<Project>(Project::ProjectList{alias(original,"s")},f.outer);analyzed->set_analyzed();
    check(complete->apply(analyzed)==analyzed && calls->value()==count,"analyzed host skipped");
    const auto context=AnalysisContext::get();
    auto failure_sub=make_node<ScalarSubquery>(f.pending());
    auto failure_host=make_node<Project>(Project::ProjectList{alias(failure_sub,"s")},f.outer);
    auto failing=make_node<ResolveSubquery>(ResolveSubquery::ExecuteSameContext::make(access,std::tuple{failure_host,context},[](PlanningOwnerAccess &,const std::tuple<PlanningBorrow<const Project>,PlanningBorrow<const AnalysisContext>> &captured,const LogicalPlan::Ptr &)->LogicalPlan::Ptr{
        const auto &failure_host=std::get<0>(captured);const auto &context=std::get<1>(captured);
        check(AnalysisContext::get()->values().outer_plan==failure_host,"callback receives owning host scope");
        check(AnalysisContext::get()->values().relation_cache==context->values().relation_cache,"recursive analysis shares relation cache");
        throw std::runtime_error("injected recursive analysis failure");
    }));
    bool threw=false;try{failing->apply(failure_host);}catch(const std::runtime_error &e){threw=std::string(e.what())=="injected recursive analysis failure";}
    check(threw && AnalysisContext::get()==context,"callback failure propagates and restores AnalysisContext");
}
void outer_collection_and_having() {
    Fixture f;auto outer=make_node<OuterReference>(f.a);
    auto all_outer=aggregate({outer,outer});
    const auto refs=SubExprUtils::get_outer_references(*all_outer);
    check(refs.size()==1 && CurrentAccess::get().cast<const AggregateExpression>(refs[0]) && !SubExprUtils::contains_outer(*refs[0]),"outer-only aggregate collected whole with wrappers stripped");
    auto repeated=make_node<Project>(Project::ProjectList{alias(outer,"x"),alias(outer,"y")},f.inner);
    check(SubExprUtils::get_outer_references(*repeated).size()==2,"outer collection preserves repetitions");
    auto mixed=aggregate({outer,f.b});
    bool rejected=false;try{SubExprUtils::get_outer_references(*mixed);}catch(const AnalysisException &e){rejected=e.condition=="UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.AGGREGATE_FUNCTION_MIXED_OUTER_LOCAL_REFERENCES" && e.parameters.at("function")==mixed->sql() && e.sql_state=="0A000";}
    check(rejected,"mixed outer/local aggregate rejects");
    auto host=Host::create(f);
    auto aggs=make_node<ResolveAggregateFunctions>(nullptr,false);
    auto grouping=make_node<ResolveGroupingAnalytics>(f.manager,f.settings,aggs,false,host->subqueries());
    auto plan=make_node<Aggregate>(Expression::Children{make_node<Cube>(BaseGroupingSets::Groups{{f.a}})},Aggregate::AggregateList{f.a},f.outer);
    auto scalar=make_node<ScalarSubquery>(f.pending());
    auto having=make_node<UnresolvedHaving>(make_node<IsNotNull>(scalar),plan);
    auto out=CurrentAccess::get().cast<const Filter>(grouping->apply(having));
    check(out && out->resolved() && CurrentAccess::get().cast<const Aggregate>(out->child()),"real grouping HAVING calls ResolveSubquery through source fake Project");
    check(AnalysisContext::get()->values().outer_plan==nullptr,"HAVING recursion leaves no context leak");
}
}

TEST(CatalystResolveSubquery, RecursiveResolution) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { recursive_resolution(); });
}

TEST(CatalystResolveSubquery, GuardsAndRebuild) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { guards_and_rebuild(); });
}

TEST(CatalystResolveSubquery, OuterCollectionAndHaving) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { outer_collection_and_having(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
