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
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/resolver/analyzer_bridge_state.hpp"
#include "lemo/catalyst/analysis/resolver/resolver_extension.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <type_traits>
namespace {
using namespace lemo::catalyst;
using Plan = LogicalPlan::Ptr;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
void check(bool b, const char *s) { if (!b) throw std::runtime_error(s); }
class Plugin final : public CatalogPlugin {
    struct GCArgs {std::tuple<> fields;};friend struct NodeFactory<Plugin>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CatalogPlugin(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{CatalogPlugin::Trace(v);fields_.Trace(v);}
    void initialize(std::string, CaseInsensitiveStringMap) const override {}
    std::string name() const override { return "spark_catalog"; }
private:PlanningFields<>fields_;
};
class Session final : public SessionCatalog {
    struct GCArgs {BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),{}};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SessionCatalog::Trace(v);fields_.Trace(v);}
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) const override {}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f) const override {f(s);}
private:PlanningFields<>fields_;
};
auto catalog() { return make<CatalogManager>(make<Plugin>(), make<Session>()); }
auto input() { return make<Project>(Project::ProjectList{make<Alias>(
    make<Literal>(duckdb::Value::INTEGER(1)), "x")}, make<OneRowRelation>()); }
class ProbeRule final : public Rule<LogicalPlan> {
public:using Body=PlanningClosure<void()>;
private:
    using BodyStored=typename FieldCodec<Body>::Stored;
    struct GCArgs{std::string name;std::tuple<BodyStored,size_t>fields;};friend struct NodeFactory<ProbeRule>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {"AnalyzerHybridEntryProbe",{FieldCodec<Body>::store(access,{}),0}};}
public:
    ProbeRule(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Rule(access,std::move(args.name)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Rule<LogicalPlan>::Trace(v);fields_.Trace(v);}
    void set_body(Body body)const{auto access=CurrentAccess::get();fields_.get<0>()=FieldCodec<Body>::store(access,std::move(body));}
    size_t calls()const{return fields_.get<1>();}
    Ptr apply(const Ptr &p) const override {++fields_.get<1>();auto access=CurrentAccess::get();const auto body=FieldRead<BodyStored>::read(access,fields_.get<0>());if(body)body();return p;}
private:mutable PlanningFields<BodyStored,size_t>fields_;
};
// Explicit rule/check fixture. No default Analyzer batches or native SQL support.
class EntryAnalyzer final : public Analyzer {
    using ExtensionMembers=std::vector<cppgc::Member<const ResolverExtension>>;
    struct GCArgs{BaseGCArgs base;std::tuple<cppgc::Member<const ProbeRule>,ExtensionMembers,cppgc::Member<const QueryPlanningTracker>,size_t,size_t,size_t>fields;};
    friend struct NodeFactory<EntryAnalyzer>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> manager,AnalyzerSettings settings={}){return {prepare_base(access,std::move(manager),std::move(settings)),{access.member(make<ProbeRule>()),{},nullptr,0,0,0}};}
public:
    EntryAnalyzer(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Analyzer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Analyzer::Trace(v);fields_.Trace(v);}
    auto rule()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    void set_expected_tracker(PlanningBorrow<const QueryPlanningTracker> tracker)const{auto access=CurrentAccess::get();fields_.get<2>()=access.member(tracker);}
    void set_extensions(const std::vector<PlanningBorrow<const ResolverExtension>> &values)const{auto access=CurrentAccess::get();ExtensionMembers members;for(const auto &value:values)members.push_back(access.member(value));fields_.get<1>()=std::move(members);}
    size_t checks()const{return fields_.get<3>();}size_t extension_reads()const{return fields_.get<4>();}size_t metadata_extension_reads()const{return fields_.get<5>();}
    void check_analysis0(const Ptr &) const override {
        ++fields_.get<3>();check(AnalysisHelperContext::in_analyzer()>0,"check is inside source Analyzer scope");
        auto access=CurrentAccess::get();const auto tracker=access.local(fields_.get<2>());
        if(tracker)check(QueryPlanningTracker::get()==&*tracker,"check receives tracked fixed-point scope");
    }
    std::vector<PlanningBorrow<const ResolverExtension>> single_pass_resolver_extensions()const override{++fields_.get<4>();auto access=CurrentAccess::get();std::vector<PlanningBorrow<const ResolverExtension>> result;for(const auto &value:fields_.get<1>())result.push_back(access.local(value));return result;}
    std::vector<PlanningBorrow<const ResolverExtension>> single_pass_metadata_resolver_extensions()const override{++fields_.get<5>();return {};}
protected:
    bool is_view(const std::vector<std::string> &)const override{return false;}
    std::vector<Batch>batches()const override{return {{"EntryProbe",once,{rule()}}};}
private:mutable PlanningFields<cppgc::Member<const ProbeRule>,ExtensionMembers,cppgc::Member<const QueryPlanningTracker>,size_t,size_t,size_t>fields_;
};
class Extension final : public ResolverExtension {
    struct GCArgs{std::tuple<size_t>fields;};friend struct NodeFactory<Extension>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:
    Extension(PlanningOwnerAccess &access,GCArgs &&args)noexcept:ResolverExtension(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{ResolverExtension::Trace(v);fields_.Trace(v);}
    std::optional<Plan> resolve_operator(const Plan &p,const LogicalPlanResolver &)const override{
        if(!dynamic_cast<const Repartition *>(&*p))return {};
        ++fields_.get<0>();check(AnalysisHelperContext::in_analyzer()>0,"new Resolver receives source analyzer scope and extensions");return make<OneRowRelation>();
    }
    std::string name()const override{return "EntryExtensionFixture";}
    size_t calls()const{return fields_.get<0>();}
private:mutable PlanningFields<size_t>fields_;
};
void analyzed_shortcut() {
    static_assert(std::is_abstract_v<Analyzer>, "missing batches/check body must prevent construction");
    auto analyzer=make<EntryAnalyzer>(PlanningBorrow<const CatalogManager>{});
    auto tracker=make<QueryPlanningTracker>();
    auto plan = input(); plan->set_analyzed();
    const auto depth = AnalysisHelperContext::in_analyzer();
    check(analyzer->execute_and_check(plan, *tracker) == plan, "already analyzed returns original before catalog access");
    check(!analyzer->rule()->calls() && !analyzer->checks() && !analyzer->extension_reads() && !analyzer->metadata_extension_reads() &&
          AnalysisHelperContext::in_analyzer() == depth && tracker->rules().empty(), "shortcut does not enter new analysis or tracker work");
}
void real_paths_and_scope() {
    AnalysisHelperContext::TestingScope testing(true);
    for (int mode = 0; mode != 3; ++mode) {
        AnalyzerSettings settings;
        settings.hybrid_analyzer.single_pass_resolver_enabled = mode == 1;
        settings.hybrid_analyzer.dual_run_enabled = mode == 2;
        settings.rule_executor.testing = true;
        auto tracker=make<QueryPlanningTracker>();
        auto analyzer=make<EntryAnalyzer>(catalog(),settings);
        analyzer->set_expected_tracker(tracker);
        analyzer->rule()->set_body(closure<ProbeRule::Body>(std::tuple{tracker},[](PlanningOwnerAccess &,const std::tuple<PlanningBorrow<const QueryPlanningTracker>> &captures){
            check(AnalysisHelperContext::in_analyzer()>0 && QueryPlanningTracker::get()==&*std::get<0>(captures),"entry calls real tracked RuleExecutor in Analyzer scope");
        }));
        const auto parent = AnalysisContext::get();
        auto result = analyzer->execute_and_check(input(), *tracker);
        check(result->resolved() && analyzer->rule()->calls() == (mode == 1 ? 0 : 2) && analyzer->checks() == (mode == 1 ? 0 : 1),
              "source Hybrid selects fixed/solo/dual paths through inherited entry");
        check(analyzer->extension_reads() == 1 && analyzer->metadata_extension_reads() == 1, "entry creates configured Resolver even for fixed route as source does");
        check(AnalysisHelperContext::in_analyzer() == 0 && AnalysisContext::get() == parent && !QueryPlanningTracker::get(),
              "entry restores analyzer depth, context and tracker");
        check(tracker->phases().empty(), "QueryExecution remains phase authority");
    }
}
void fresh_resolver_extensions_and_failure() {
    AnalyzerSettings solo; solo.hybrid_analyzer.single_pass_resolver_enabled = true;
    auto analyzer=make<EntryAnalyzer>(catalog(),solo);
    auto extension = make<Extension>(); analyzer->set_extensions({extension});
    auto tracker=make<QueryPlanningTracker>();
    for (int i = 0; i != 2; ++i) {
        auto result = analyzer->execute_and_check(make<Repartition>(2, true, make<OneRowRelation>()), *tracker);
        check(dynamic_cast<const OneRowRelation *>(&*result), "per-call Resolver consumes declared extensions");
    }
    check(extension->calls() == 2 && analyzer->extension_reads() == 2 && analyzer->metadata_extension_reads() == 2 && !analyzer->rule()->calls(),
          "each call owns fresh Resolver/Guard/Hybrid instead of reusing one-shot state");
    auto failing=make<EntryAnalyzer>(catalog());
    failing->rule()->set_body(closure<ProbeRule::Body>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &){throw std::domain_error("rule failed");}));
    const auto context = AnalysisContext::get();
    auto bridge = make<AnalyzerBridgeState>(); context->set_single_pass_resolver_bridge_state(bridge);
    auto plan = input();
    try { failing->execute_and_check(plan, *tracker); throw std::runtime_error("rule failure lost"); }
    catch (const std::domain_error &) {}
    check(!plan->analyzed() && !failing->checks() && AnalysisHelperContext::in_analyzer() == 0 &&
          AnalysisContext::get() == context && context->get_single_pass_resolver_bridge_state() == bridge && !QueryPlanningTracker::get(),
          "failure prevents acceptance and restores all entry scopes");
    context->set_single_pass_resolver_bridge_state({});
}
} // namespace

TEST(AnalyzerHybridEntry, AnalyzedShortcut) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { analyzed_shortcut(); });
}

TEST(AnalyzerHybridEntry, RealPathsAndScope) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { real_paths_and_scope(); });
}

TEST(AnalyzerHybridEntry, FreshResolverExtensionsAndFailure) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { fresh_resolver_extensions_and_failure(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
