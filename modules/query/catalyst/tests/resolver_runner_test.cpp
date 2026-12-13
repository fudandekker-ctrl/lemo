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
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/resolver/resolver_runner.hpp"
#include "lemo/catalyst/analysis/resolver/analyzer_bridge_state.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
using Plan=LogicalPlan::Ptr;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F function) {auto access=CurrentAccess::get();return Callback::make(access,captures,function);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
void check(bool value,const char *message) {if(!value)throw std::runtime_error(message);}
class Plugin final : public CatalogPlugin {
    struct GCArgs {std::tuple<std::string> fields;};friend struct NodeFactory<Plugin>;
    static GCArgs prepare(PlanningOwnerAccess &) {return {{std::string{}}};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&args) noexcept : CatalogPlugin(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {CatalogPlugin::Trace(v);fields_.Trace(v);}
    void initialize(std::string name,CaseInsensitiveStringMap) const override {fields_.get<0>()=std::move(name);}
    std::string name() const override {return fields_.get<0>();}
private:mutable PlanningFields<std::string> fields_;
};
class Session final : public SessionCatalog {
    struct GCArgs {BaseGCArgs base;std::tuple<std::string> fields;};friend struct NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access) {return {prepare_base(access),{"default"}};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args) noexcept : SessionCatalog(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {SessionCatalog::Trace(v);fields_.Trace(v);}
    std::string get_current_database() const override {return fields_.get<0>();}
    void set_current_database(const std::string &name) const override {fields_.get<0>()=name;}
    void set_current_database_with_name_check(const std::string &name,const std::function<void(const std::string &)> &check_name) const override {check_name(name);fields_.get<0>()=name;}
private:mutable PlanningFields<std::string> fields_;
};
auto catalog() {auto plugin=make<Plugin>();plugin->initialize("spark_catalog",CaseInsensitiveStringMap{});return make<CatalogManager>(plugin,make<Session>());}
auto nested_project(Plan input) {
    auto literal=make<Literal>(duckdb::Value::INTEGER(7));auto inner=make<Alias>(literal,"inner");auto outer=make<Alias>(inner,"outer");
    return make<Project>(Project::ProjectList{outer},std::move(input));
}
bool clean_project(const Plan &plan) {
    auto project=cast<const Project>(plan);if(!project || project->project_list().size()!=1)return false;
    auto outer=cast<const Alias>(project->project_list()[0]);
    return outer && outer->name()=="outer" && dynamic_cast<const Literal *>(outer->child().operator->());
}
class Probe final : public lemo::execution::PlanningHeapObject {
    struct GCArgs {std::tuple<std::vector<std::string>,std::vector<int>,cppgc::Member<const LogicalPlan>> fields;};friend struct NodeFactory<Probe>;
    static GCArgs prepare(PlanningOwnerAccess &) {return {{{},{},{}}};}
public:
    Probe(PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void event(std::string value) const {fields_.get<0>().push_back(std::move(value));}
    std::vector<std::string> events() const {return fields_.get<0>();}
    void record(int value) const {fields_.get<1>().push_back(value);}
    std::vector<int> calls() const {return fields_.get<1>();}
    void observe(Plan value) const {auto access=CurrentAccess::get();fields_.get<2>()=access.member(value);}
    Plan observed() const {auto access=CurrentAccess::get();return access.local(fields_.get<2>());}
private:mutable PlanningFields<std::vector<std::string>,std::vector<int>,cppgc::Member<const LogicalPlan>> fields_;
};
using ProbePtr=PlanningBorrow<const Probe>;
using Check=ResolverRunner::ExtendedCheck;
using Sink=PlanningPlanChangeLogSettings::Sink;
auto sink(ProbePtr probe) {return closure<Sink>(probe,[](PlanningOwnerAccess &,const ProbePtr &p,PlanChangeLogLevel,const std::string &event){p->event(event);});}
void context_cleanup_and_checks() {
    auto relation=make<UnresolvedRelation>(std::vector<std::string>{"table"});auto bridge=make<AnalyzerBridgeState>();
    bridge->insert_or_assign(relation,make<OneRowRelation>());
    auto input=nested_project(relation);auto resolver=make<Resolver>(catalog());auto probe=make<Probe>();
    ResolverRunnerSettings settings;settings.rule_executor.testing=true;settings.rule_executor.plan_change_log.sink=sink(probe);
    auto tracked_bridge=make<AnalyzerBridgeState>();AnalysisContext::get()->set_single_pass_resolver_bridge_state(tracked_bridge);
    auto parent_plan=make<OneRowRelation>();
    AnalysisContext::with_outer_plan(parent_plan,[&] {
        auto parent=AnalysisContext::get();auto old_cache=parent->values().relation_cache;
        using Captures=std::tuple<ProbePtr,AnalysisContext::Ptr,PlanningBorrow<const AnalysisRelationCache>,PlanningBorrow<const AnalyzerBridgeState>>;
        auto first=closure<Check>(Captures{probe,parent,old_cache,tracked_bridge},[](PlanningOwnerAccess &,const Captures &c,const Plan &processed) {
            auto p=std::get<0>(c);p->record(1);p->observe(processed);
            check(clean_project(processed),"extended check receives post-CleanupAliases tree");
            check(!p->events().empty(),"actual RuleExecutor post-processing precedes extended checks");
            auto context=AnalysisContext::get();
            check(context!=std::get<1>(c) && !context->values().outer_plan && context->values().relation_cache!=std::get<2>(c),"runner isolates ordinary analysis context and relation cache");
            check(context->get_single_pass_resolver_bridge_state()==std::get<3>(c),"source reset preserves tracked bridge rather than replacing it with explicit argument");
        });
        auto second=closure<Check>(probe,[](PlanningOwnerAccess &,const ProbePtr &p,const Plan &processed) {
            p->record(2);check(processed==p->observed(),"checks see same processed tree in order");
        });
        auto runner=make<ResolverRunner>(resolver,std::vector<Check>{first,second},settings);
        auto result=runner->resolve(input,bridge);
        check(result==probe->observed() && probe->calls()==std::vector<int>{1,2} && clean_project(result) && !result->analyzed(),"runner returns checked post-processed plan without marking analyzed");
        check(AnalysisContext::get()==parent && parent->values().outer_plan==parent_plan,"normal completion restores original context identity");
    });
}
class ReturnInputExtension final : public ResolverExtension {
    struct GCArgs {};friend struct NodeFactory<ReturnInputExtension>;
    static GCArgs prepare(PlanningOwnerAccess &) {return {};}
public:
    ReturnInputExtension(PlanningOwnerAccess &access,GCArgs &&) noexcept : ResolverExtension(access) {}
    std::optional<Plan> resolve_operator(const Plan &input,const LogicalPlanResolver &) const override {return input;}
    std::string name() const override {return "runner-test-extension";}
};
void validation_precedes_postprocessing() {
    auto input=make<Repartition>(2,true,nested_project(make<OneRowRelation>()));auto extension=make<ReturnInputExtension>();
    auto make_resolver=[&] {return make<Resolver>(catalog(),Resolver::Extensions{extension});};
    auto parent=AnalysisContext::get();auto probe=make<Probe>();
    ResolverRunnerSettings enabled;enabled.rule_executor.plan_change_log.sink=sink(probe);
    auto count=closure<Check>(probe,[](PlanningOwnerAccess &,const ProbePtr &p,const Plan &){p->record(1);});
    auto validating=make<ResolverRunner>(make_resolver(),std::vector<Check>{count},enabled);
    try {validating->resolve(input);throw std::runtime_error("validator accepted an unsupported extension operator");}
    catch(const ExtendedAnalysisException &error) {
        check(error.condition=="INTERNAL_ERROR" && error.sql_state=="XX000" && CurrentAccess::get().borrow(error.plan())==input,"source validator wrapper retains structured error and rejected plan");
    }
    check(probe->events().empty() && probe->calls().empty() && AnalysisContext::get()==parent,"validation failure prevents cleanup/checks and restores caller context");
    ResolverRunnerSettings disabled=enabled;disabled.validation_enabled=false;
    auto inspect=closure<Check>(probe,[](PlanningOwnerAccess &,const ProbePtr &p,const Plan &processed) {
        p->record(1);auto repartition=cast<const Repartition>(processed);
        check(repartition && clean_project(repartition->child()),"validation off still performs mandatory cleanup before checks");
    });
    auto unvalidated=make<ResolverRunner>(make_resolver(),std::vector<Check>{inspect},disabled);auto result=unvalidated->resolve(input);
    check(result->resolved() && probe->calls().size()==1 && !probe->events().empty() && AnalysisContext::get()==parent,"optional validator setting does not disable post-processing or extended checks");
}
void failure_boundaries() {
    auto parent=AnalysisContext::get();auto plan=nested_project(make<OneRowRelation>());auto probe=make<Probe>();
    auto first=closure<Check>(probe,[](PlanningOwnerAccess &,const ProbePtr &p,const Plan &processed) {check(clean_project(processed),"cleanup precedes failing extension");p->record(1);});
    auto second=closure<Check>(probe,[](PlanningOwnerAccess &,const ProbePtr &p,const Plan &) {p->record(2);throw std::domain_error("extended analysis failed");});
    auto third=closure<Check>(probe,[](PlanningOwnerAccess &,const ProbePtr &p,const Plan &) {p->record(3);});
    auto extended=make<ResolverRunner>(make<Resolver>(catalog()),std::vector<Check>{first,second,third});
    try {extended->resolve(plan);throw std::runtime_error("extended failure was hidden");}catch(const std::domain_error &) {}
    check(probe->calls()==std::vector<int>{1,2} && AnalysisContext::get()==parent,"check failure stops later checks and restores analysis context");
    auto metadata_probe=make<Probe>();auto finish=closure<Check>(metadata_probe,[](PlanningOwnerAccess &,const ProbePtr &p,const Plan &){p->record(1);});
    auto metadata_failure=make<ResolverRunner>(make<Resolver>(catalog()),std::vector<Check>{finish});
    try {metadata_failure->resolve(nested_project(make<UnresolvedRelation>(std::vector<std::string>{"unavailable"})));throw std::runtime_error("native metadata failure was hidden");}
    catch(const UnsupportedAnalysisPath &) {}
    check(metadata_probe->calls().empty() && AnalysisContext::get()==parent,"metadata failure does not reach validation/post-processing/check success");
}
}

TEST(ResolverRunner, ContextCleanupAndChecks) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        AnalysisContext::with_new_analysis_context([] { context_cleanup_and_checks(); });
    });
}

TEST(ResolverRunner, ValidationPrecedesPostprocessing) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        AnalysisContext::with_new_analysis_context([] { validation_precedes_postprocessing(); });
    });
}

TEST(ResolverRunner, FailureBoundaries) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        AnalysisContext::with_new_analysis_context([] { failure_boundaries(); });
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
