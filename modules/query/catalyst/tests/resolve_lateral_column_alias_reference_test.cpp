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
#include "lemo/catalyst/analysis/resolve_lateral_column_alias_reference.hpp"
#include "lemo/catalyst/analysis/resolve_references.hpp"
#include "lemo/catalyst/analysis/unresolved_having.hpp"
#include "lemo/catalyst/analysis/temp_resolved_column.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/unresolved_function.hpp"
#include "lemo/catalyst/expressions/lateral_column_alias_reference.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/nondeterministic.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
namespace d=duckdb;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F> void error(F action,const std::string &condition){try{action();}catch(const AnalysisException &e){check(e.condition==condition,"unexpected analysis error");return;}throw std::runtime_error("missing error");}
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
// Metadata only. There is no C++ RNG, UDF evaluator or partition state.
class RandomFixture final : public NondeterministicExpression<LeafExpression> {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<int64_t> fields;};friend struct lemo::catalyst::NodeFactory<RandomFixture>;static GCArgs prepare(PlanningOwnerAccess &access,int64_t seed){auto origin=capture_origin();return {std::move(origin),prepare_children(access,Children{}),{seed}};}
public:
    RandomFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:NondeterministicExpression<LeafExpression>(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{NondeterministicExpression<LeafExpression>::Trace(v);fields_.Trace(v);}
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::DOUBLE; }
    std::string node_name() const override { return "MetadataRandomFixture"; }
    std::string arg_string(int32_t) const override { return std::to_string(fields_.get<0>()); }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return fields_.get<0>() == static_cast<const RandomFixture &>(e).fields_.get<0>(); }
    size_t parameter_hash() const override { return std::hash<int64_t>{}(fields_.get<0>()); }
    Ptr copy_with_children(Children) const override { return make_node<RandomFixture>(fields_.get<0>()); }
private:
    PlanningFields<int64_t> fields_;
};
// Describes a resolved aggregate only. No kernel or state implementation is supplied.
// Reference resolution must never request execution state from this fixture.
class Function final : public AggregateFunction {
    struct GCArgs{PreparedOrigin origin;std::tuple<std::vector<cppgc::Member<const Expression>>> fields;};friend struct lemo::catalyst::NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children args){auto origin=capture_origin();return {std::move(origin),{FieldCodec<Children>::store(access,std::move(args))}};}
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{AggregateFunction::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children()const override{return this->member_view(fields_.get<0>());}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    duckdb::LogicalType agg_buffer_schema() const override { throw std::logic_error("execution state requested during reference resolution"); }
    BufferAttributes agg_buffer_attributes() const override { throw std::logic_error("execution state requested"); }
    BufferAttributes input_agg_buffer_attributes() const override { throw std::logic_error("execution state requested"); }
    std::string node_name() const override { return "AggregateMetadataFixture"; }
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
auto integer(){return make_node<Literal>(duckdb::Value::INTEGER(1));}
auto name(const std::string &value){return make_node<UnresolvedAttribute>(std::vector<std::string>{value});}
auto alias(Expression::Ptr child,const std::string &value){return make_node<Alias>(std::move(child),value);}
auto leaf(){return make_node<OneRowRelation>();}
struct Fixture {
    PlanningBorrow<const CatalogManager> manager=make_node<CatalogManager>(make_node<Plugin>(),make_node<Session>());
    ColumnResolutionSettings settings=exact_settings();
    PlanningBorrow<const ResolveReferences> refs=make_node<ResolveReferences>(manager,settings,nullptr,false);
    PlanningBorrow<const ResolveLateralColumnAliasReference> lca=make_node<ResolveLateralColumnAliasReference>();
};
// Exact adjacent-rule fixture; not a default Analyzer or full CheckAnalysis.
class Executor final:public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<cppgc::Member<const ResolveReferences>,cppgc::Member<const ResolveLateralColumnAliasReference>> fields;};friend struct lemo::catalyst::NodeFactory<Executor>;static GCArgs prepare(PlanningOwnerAccess &access,Fixture &f){return {{access.member(f.refs),access.member(f.lca)}};}
public:Executor(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "LCAResolutionFixture";}
    RuleExecutorSettings settings()const override{RuleExecutorSettings s;s.testing=true;return s;}
    std::vector<Batch>batches()const override{auto access=CurrentAccess::get();return {{"LCA fixture",fixed_point(20,true),{access.local(fields_.get<0>()),access.local(fields_.get<1>())}}};}
private:PlanningFields<cppgc::Member<const ResolveReferences>,cppgc::Member<const ResolveLateralColumnAliasReference>> fields_;
};
void marker_contracts(){
    auto a=make_node<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    auto marker=make_node<LateralColumnAliasReference>(a,std::vector<std::string>{"a"},a);
    check(marker->children().empty() && marker->references().empty() && marker->resolved() && !marker->foldable(),"LCA hidden leaf contract");
    auto fresh=CurrentAccess::get().cast<const LateralColumnAliasReference>(marker->new_instance());
    check(fresh->expr_id()!=marker->expr_id() && fresh->a()==a,"newInstance changes ne only");
    auto different=make_node<LateralColumnAliasReference>(a,std::vector<std::string>{"x"},a);
    auto different_a=make_node<LateralColumnAliasReference>(a,std::vector<std::string>{"a"},a->with_expr_id(ExprId::new_expr_id()));
    auto equal=make_node<LateralColumnAliasReference>(a,std::vector<std::string>{"a"},a);
    check(!marker->fast_equals(*different) && !marker->fast_equals(*different_a) && marker->fast_equals(*equal) && marker->hash_code()==equal->hash_code(),"all hidden fields participate in structural equality/hash");
    size_t visits=0;marker->foreach([&](const Expression::Ptr &){++visits;});check(visits==1,"leaf traversal hides payload");
}
void project_contracts(){
    Fixture f;auto executor=make_node<Executor>(f);
    auto a=alias(integer(),"a"),b=alias(name("a"),"b"),c=alias(name("b"),"c");
    auto input=make_node<Project>(Project::ProjectList{a,b,c},leaf());
    auto result=executor->execute(input);
    check(result->resolved() && !result->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE) && !result->analyzed(),"adjacent rules resolve chained aliases without accepting analysis");
    auto output=result->output();check(output.size()==3 && output[0]->expr_id()==a->expr_id() && output[1]->expr_id()==b->expr_id() && output[2]->expr_id()==c->expr_id(),"public output identities survive projection splitting");
    check(executor->execute(result)->fast_equals(*result),"resolved project is stable");
    auto column=make_node<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    auto data=make_node<LocalRelation>(LogicalPlan::Attributes{column});
    auto shadow=CurrentAccess::get().cast<const Project>(f.refs->apply(make_node<Project>(Project::ProjectList{a,b},data)));
    check(CurrentAccess::get().cast<const Alias>(shadow->project_list()[1])->child()->fast_equals(*column),"input column precedes LCA");
    auto random=make_node<RandomFixture>(9);
    auto once=executor->execute(make_node<Project>(Project::ProjectList{alias(random,"r"),alias(name("r"),"s")},leaf()));
    size_t count=0;once->foreach([&](const LogicalPlan::Ptr &p){for(const auto &e:p->expressions())e->foreach([&](const Expression::Ptr &x){if(CurrentAccess::get().cast<const RandomFixture>(x))++count;});});
    check(count==1,"alias computation is pushed once rather than inlined at references");
    auto duplicate=alias(integer(),"a");
    auto duplicates=make_node<Project>(Project::ProjectList{a,duplicate},leaf());
    check(f.refs->apply(duplicates)->resolved(),"unreferenced duplicate aliases are legal");
    error([&]{f.refs->apply(make_node<Project>(Project::ProjectList{a,duplicate,alias(name("a"),"z")},leaf()));},"AMBIGUOUS_LATERAL_COLUMN_ALIAS");
    auto unparsed=make_node<UnresolvedFunction>(std::vector<std::string>{"missing"},Expression::Children{},false);
    auto wrapped=CurrentAccess::get().cast<const Project>(f.refs->apply(make_node<Project>(Project::ProjectList{alias(unparsed,"a"),b},leaf())));
    auto marker=CurrentAccess::get().cast<const LateralColumnAliasReference>(CurrentAccess::get().cast<const Alias>(wrapped->project_list()[1])->child());
    check(marker && !marker->resolved(),"unresolved prior alias still becomes hidden LCA");
    AnalysisContext::with_outer_plan(make_node<Project>(Project::ProjectList{column},data),[&]{
        auto protected_plan=f.refs->apply(make_node<Project>(wrapped->project_list().to_vector(),leaf()));
        check(!protected_plan->resolved() && !protected_plan->tree_pattern_bits().contains_pattern(TreePattern::OUTER_REFERENCE),"unresolved LCA is not captured by outer scope");
    });
    auto structure=alias(make_node<Literal>(duckdb::Value::STRUCT({{"field",duckdb::Value::INTEGER(1)}})),"s");
    auto field=alias(make_node<UnresolvedAttribute>(std::vector<std::string>{"s","field"}),"f");
    check(f.refs->apply(make_node<Project>(Project::ProjectList{structure,field},leaf()))->resolved(),"nested fields resolve through existing native struct metadata");
    const auto phase1=f.refs->apply(make_node<Project>(Project::ProjectList{a,b},leaf()));
    check(make_node<ResolveLateralColumnAliasReference>(false)->apply(phase1)==phase1,"disabled phase2 is stable");
    auto disabled_settings=f.settings;disabled_settings.lateral_column_alias_implicit_enabled=false;
    auto disabled_refs=make_node<ResolveReferences>(f.manager,disabled_settings,PlanningBorrow<const CollationRulesRunner>{},false);
    check(!disabled_refs->apply(make_node<Project>(Project::ProjectList{a,b},leaf()))->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE),"phase1 switch retains unresolved names without markers");
    auto array=make_node<Literal>(duckdb::Value::LIST(duckdb::LogicalType::INTEGER,{duckdb::Value::INTEGER(1)}));
    auto generator_alias=alias(make_node<Explode>(array),"generated");
    auto generator_project=f.refs->apply(make_node<Project>(Project::ProjectList{generator_alias,alias(name("generated"),"copy")},leaf()));
    check(!generator_project->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE),"aliased Generator waits for ExtractGenerator rather than capturing stale output IDs");

    auto guarded=make_node<Project>(Project::ProjectList{alias(make_node<TempResolvedColumn>(a->to_attribute(),std::vector<std::string>{"a"}),"temp")},phase1);
    check(f.lca->apply(guarded)==guarded,"TEMP_RESOLVED_COLUMN guards entire plan");
}
void aggregate_contracts(){
    Fixture f;auto executor=make_node<Executor>(f);
    auto a=make_node<AttributeReference>("a",duckdb::LogicalType::INTEGER),b=make_node<AttributeReference>("b",duckdb::LogicalType::INTEGER);
    auto data=make_node<LocalRelation>(LogicalPlan::Attributes{a,b});
    auto g=alias(a,"g"),h=alias(name("g"),"h");
    auto input=make_node<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{g,h},data);
    auto outer_aggregate=make_node<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{g},data);
    auto outer_having=make_node<UnresolvedHaving>(integer(),outer_aggregate);
    AnalysisContext::with_outer_plan(outer_having,[&]{
        auto from_input=CurrentAccess::get().cast<const Project>(f.refs->apply(make_node<Project>(Project::ProjectList{alias(name("a"),"x")},leaf())));
        auto from_output=CurrentAccess::get().cast<const Project>(f.refs->apply(make_node<Project>(Project::ProjectList{alias(name("g"),"x")},leaf())));
        auto input_ref=CurrentAccess::get().cast<const OuterReference>(CurrentAccess::get().cast<const Alias>(from_input->project_list()[0])->child());
        auto output_ref=CurrentAccess::get().cast<const OuterReference>(CurrentAccess::get().cast<const Alias>(from_output->project_list()[0])->child());
        check(input_ref && input_ref->expr_id()==a->expr_id() && output_ref && output_ref->expr_id()==g->expr_id(),"HAVING outer scope resolves Aggregate input then output");
    });

    auto result=executor->execute(input);
    check(CurrentAccess::get().cast<const Project>(result) && result->resolved() && !result->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE),"eligible Aggregate lifts expression references to Project");
    check(result->output().at(0)->expr_id()==g->expr_id() && result->output().at(1)->expr_id()==h->expr_id(),"aggregate output ExprIds retained");
    auto aggregate_one=make_node<AggregateExpression>(make_node<Function>(Expression::Children{b}),AggregateMode::Complete,false);
    auto aggregate_two=make_node<AggregateExpression>(make_node<Function>(Expression::Children{b}),AggregateMode::Complete,false);
    auto sum=alias(aggregate_one,"total");
    auto sums=make_node<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{sum,alias(name("total"),"again"),alias(aggregate_two,"duplicate")},data);
    auto lifted=f.lca->apply(f.refs->apply(sums));
    auto lower=CurrentAccess::get().cast<const Aggregate>(CurrentAccess::get().cast<const Project>(lifted)->child());
    check(lower && lower->aggregate_expressions().size()==1,"canonicalized aggregates with different result IDs share one extracted computation");
    error([&]{f.refs->apply(make_node<Aggregate>(LogicalPlan::Expressions{name("h")},Aggregate::AggregateList{g,h},data));},"UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_GROUP_BY");
    auto frame=make_node<SpecifiedWindowFrame>(RowFrame,make_node<UnboundedPreceding>(),make_node<UnboundedFollowing>());
    auto spec=make_node<WindowSpecDefinition>(Expression::Children{},SortOrder::Ordering{},frame);
    auto grouped_window=make_node<WindowExpression>(make_node<AggregateExpression>(make_node<Function>(Expression::Children{a}),AggregateMode::Complete,false),spec);
    auto window_input=make_node<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{g,h,alias(grouped_window,"window")},data);
    auto window_phase1=f.refs->apply(window_input);
    check(!window_phase1->resolved(),"Aggregate with resolved Window expressions is not a resolved operator");
    auto window_lift=f.lca->apply(window_phase1);
    check(CurrentAccess::get().cast<const Project>(window_lift) && CurrentAccess::get().cast<const Aggregate>(window_lift->children()[0]),"Window-ready exception permits Aggregate lifting before window extraction");
    auto lca_spec=make_node<WindowSpecDefinition>(Expression::Children{name("g")},SortOrder::Ordering{},frame);
    auto bad_window=make_node<Project>(Project::ProjectList{g,alias(make_node<WindowExpression>(integer(),lca_spec),"bad")},data);
    error([&]{f.refs->apply(bad_window);},"UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_WINDOW");
    auto invalid=make_node<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{g,h,b},data);
    auto invalid_phase1=f.refs->apply(invalid);
    check(bool(CurrentAccess::get().cast<const Aggregate>(f.lca->apply(invalid_phase1))),"ungrouped attribute prevents lifting and preserves later error shape");
    auto invalid_function=make_node<AggregateExpression>(make_node<Function>(Expression::Children{name("g")}),AggregateMode::Complete,false);
    auto aggregate_lca=make_node<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{g,alias(invalid_function,"bad")},data);
    error([&]{f.lca->apply(f.refs->apply(aggregate_lca));},"UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_FUNC");
    auto inner=f.refs->apply(make_node<Project>(Project::ProjectList{a,alias(integer(),"r"),alias(name("r"),"s")},data));
    auto marker=make_node<LateralColumnAliasReference>(g->to_attribute(),std::vector<std::string>{"g"},g->to_attribute());
    auto top=make_node<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{g,alias(marker,"h")},inner);
    auto having=make_node<UnresolvedHaving>(make_node<Literal>(duckdb::Value::BOOLEAN(true)),top);
    auto rewritten=CurrentAccess::get().cast<const UnresolvedHaving>(f.lca->apply(having));
    auto preserved=rewritten?CurrentAccess::get().cast<const Aggregate>(rewritten->child()):nullptr;
    check(preserved && !rewritten->resolved() && rewritten->output().empty(),"Having keeps direct Aggregate and unresolved node shape");
    check(preserved->aggregate_expressions().at(1)->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE) && !preserved->child()->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE),"Having protects only direct Aggregate, children still resolve");
}
}

TEST(CatalystResolveLateralColumnAliasReference, MarkerContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { marker_contracts(); });
}

TEST(CatalystResolveLateralColumnAliasReference, ProjectContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { project_contracts(); });
}

TEST(CatalystResolveLateralColumnAliasReference, AggregateContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { aggregate_contracts(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
