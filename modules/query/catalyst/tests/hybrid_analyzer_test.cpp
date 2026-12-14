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
#include "lemo/catalyst/analysis/resolver/hybrid_analyzer.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/resolver/analyzer_bridge_state.hpp"
#include "lemo/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/errors/query_compilation_errors.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
using Plan = LogicalPlan::Ptr;
using Bridge=PlanningBorrow<const AnalyzerBridgeState>;
using Catalog=PlanningBorrow<const CatalogManager>;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F fn) {auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
template<class T> auto local(const lemo::execution::PlanningRoot<T> &root) {auto access=CurrentAccess::get();return access.borrow(root);}
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto one_row() { return make<OneRowRelation>(); }
auto project(int value = 1) {
    return make<Project>(Project::ProjectList{make<Alias>(
        make<Literal>(duckdb::Value::INTEGER(value)), "x")}, one_row());
}
class Plugin final : public CatalogPlugin {
    struct GCArgs {};
    friend struct NodeFactory<Plugin>;
    static GCArgs prepare(PlanningOwnerAccess &) {return {};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&) noexcept : CatalogPlugin(access) {}
    void initialize(std::string, CaseInsensitiveStringMap) const override {}
    std::string name() const override { return "spark_catalog"; }
};
class Session final : public SessionCatalog {
    struct GCArgs {BaseGCArgs base;};
    friend struct NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access) {return {prepare_base(access)};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args) noexcept : SessionCatalog(access,std::move(args.base)) {}
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) const override {}
    void set_current_database_with_name_check(const std::string &s, const std::function<void(const std::string &)> &f) const override { f(s); }
};
auto catalog() { return make<CatalogManager>(make<Plugin>(), make<Session>()); }
class Guard final : public ResolverGuard {
public:
    using Body=PlanningClosure<void()>;
private:
    using Stored=typename FieldCodec<Body>::Stored;
    struct GCArgs {BaseGCArgs base;std::tuple<Stored,size_t,bool> fields;};
    friend struct NodeFactory<Guard>;
    static GCArgs prepare(PlanningOwnerAccess &access,Catalog catalog) {return {prepare_base(access,catalog),{FieldCodec<Body>::store(access,{}),0,true}};}
public:
    Guard(PlanningOwnerAccess &access,GCArgs &&args) noexcept : ResolverGuard(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {ResolverGuard::Trace(v);fields_.Trace(v);}
    bool apply(const Plan &) const override {++fields_.get<1>();auto access=CurrentAccess::get();auto body=FieldRead<Stored>::read(access,fields_.get<0>());if(body)body();return fields_.get<2>();}
    void set_body(Body body) const {auto access=CurrentAccess::get();fields_.get<0>()=FieldCodec<Body>::store(access,std::move(body));}
    void set_accepted(bool value) const {fields_.get<2>()=value;}
    size_t calls() const {return fields_.get<1>();}
private:mutable PlanningFields<Stored,size_t,bool> fields_;
};
class AnalyzerProbe final : public Analyzer {
public:
    using Execution=PlanningClosure<Plan(const Plan &,const QueryPlanningTracker &)>;
    using Checking=PlanningClosure<void(const Plan &)>;
private:
    using E=typename FieldCodec<Execution>::Stored;using C=typename FieldCodec<Checking>::Stored;
    struct GCArgs {BaseGCArgs base;std::tuple<E,C,size_t,size_t> fields;};
    friend struct NodeFactory<AnalyzerProbe>;
    static GCArgs prepare(PlanningOwnerAccess &access,Catalog catalog) {return {prepare_base(access,catalog),{FieldCodec<Execution>::store(access,{}),FieldCodec<Checking>::store(access,{}),0,0}};}
public:
    AnalyzerProbe(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Analyzer(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {Analyzer::Trace(v);fields_.Trace(v);}
    Ptr execute_and_track(const Ptr &plan,const QueryPlanningTracker &tracker) const override {
        ++fields_.get<2>();auto access=CurrentAccess::get();auto execution=FieldRead<E>::read(access,fields_.get<0>());
        if(execution)return execution(plan,tracker);throw std::logic_error("fixture execution unspecified");
    }
    void check_analysis0(const Ptr &plan) const override {++fields_.get<3>();auto access=CurrentAccess::get();auto checking=FieldRead<C>::read(access,fields_.get<1>());if(checking)checking(plan);}
    Ptr execute_and_check(const Ptr &,const QueryPlanningTracker &) const override {throw UnsupportedAnalysisPath("test fixture, not default Analyzer");}
    void set_execution(Execution body) const {auto access=CurrentAccess::get();fields_.get<0>()=FieldCodec<Execution>::store(access,std::move(body));}
    void set_checking(Checking body) const {auto access=CurrentAccess::get();fields_.get<1>()=FieldCodec<Checking>::store(access,std::move(body));}
    size_t executions() const {return fields_.get<2>();}
protected:
    bool is_view(const std::vector<std::string> &) const override {return false;}
    std::vector<Batch> batches() const override {throw std::logic_error("fixture has no default analyzer batches");}
private:mutable PlanningFields<E,C,size_t,size_t> fields_;
};
class ResolverProbe final : public Resolver {
public:
    using Ptr=LogicalPlan::Ptr;
    using Body=PlanningClosure<Plan(const Plan &,Bridge)>;
private:
    using Stored=typename FieldCodec<Body>::Stored;
    struct GCArgs {BaseGCArgs base;std::tuple<Stored,size_t> fields;};
    friend struct NodeFactory<ResolverProbe>;
    static GCArgs prepare(PlanningOwnerAccess &access,Catalog catalog) {return {prepare_base(access,catalog),{FieldCodec<Body>::store(access,{}),0}};}
public:
    ResolverProbe(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Resolver(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {Resolver::Trace(v);fields_.Trace(v);}
    Ptr lookup_metadata_and_resolve(const Ptr &plan,Bridge bridge={}) const override {++fields_.get<1>();auto access=CurrentAccess::get();auto body=FieldRead<Stored>::read(access,fields_.get<0>());if(body)return body(plan,bridge);return Resolver::lookup_metadata_and_resolve(plan,bridge);}
    void set_body(Body body) const {auto access=CurrentAccess::get();fields_.get<0>()=FieldCodec<Body>::store(access,std::move(body));}
    size_t calls() const {return fields_.get<1>();}
private:mutable PlanningFields<Stored,size_t> fields_;
};
class ProbeState final : public lemo::execution::PlanningHeapObject {
    struct GCArgs {std::tuple<cppgc::Member<const LogicalPlan>,cppgc::Member<const LogicalPlan>,cppgc::Member<const LogicalPlan>,cppgc::Member<const AnalyzerBridgeState>,std::vector<std::string>> fields;};
    friend struct NodeFactory<ProbeState>;
    static GCArgs prepare(PlanningOwnerAccess &access) {return {{access.member(project()),access.member(project()),{},{},{}}};}
public:
    ProbeState(PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {PlanningHeapObject::Trace(v);fields_.Trace(v);}
    Plan fixed() const {auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    Plan single() const {auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
    Plan processed() const {auto access=CurrentAccess::get();return access.local(fields_.get<2>());}
    Bridge selected() const {auto access=CurrentAccess::get();return access.local(fields_.get<3>());}
    void set_fixed(Plan value) const {auto access=CurrentAccess::get();fields_.get<0>()=access.member(value);}
    void set_single(Plan value) const {auto access=CurrentAccess::get();fields_.get<1>()=access.member(value);}
    void set_processed(Plan value) const {auto access=CurrentAccess::get();fields_.get<2>()=access.member(value);}
    void set_selected(Bridge value) const {auto access=CurrentAccess::get();fields_.get<3>()=access.member(value);}
    void event(std::string value) const {fields_.get<4>().push_back(std::move(value));}
    std::vector<std::string> events() const {return fields_.get<4>();}
private:mutable PlanningFields<cppgc::Member<const LogicalPlan>,cppgc::Member<const LogicalPlan>,cppgc::Member<const LogicalPlan>,cppgc::Member<const AnalyzerBridgeState>,std::vector<std::string>> fields_;
};
using State=PlanningBorrow<const ProbeState>;
struct Fixture {
    Catalog manager=catalog();
    PlanningBorrow<const AnalyzerProbe> legacy=make<AnalyzerProbe>(manager);
    PlanningBorrow<const Guard> guard=make<Guard>(manager);
    PlanningBorrow<const ResolverProbe> resolver=make<ResolverProbe>(manager);
    QueryPlanningTracker::Ptr tracker=make<QueryPlanningTracker>();
    State state=make<ProbeState>();
    Fixture() {
        legacy->set_execution(closure<AnalyzerProbe::Execution>(state,[](PlanningOwnerAccess &,const State &s,const Plan &,const QueryPlanningTracker &){return s->fixed();}));
        resolver->set_body(closure<ResolverProbe::Body>(state,[](PlanningOwnerAccess &,const State &s,const Plan &,Bridge){return s->single();}));
    }
    std::vector<CheckAnalysis::ExtendedCheck> checks() {return {closure<CheckAnalysis::ExtendedCheck>(state,[](PlanningOwnerAccess &,const State &s,const Plan &result){s->set_processed(result);})};}
    HybridAnalyzerSettings dual(bool bridge=true) {HybridAnalyzerSettings s;s.dual_run_enabled=true;s.relation_bridging_enabled=bridge;return s;}
};
// Exact typed errors store token identity as a managed plan edge in the failure
// record. Their external native envelopes own only explicit Roots.
struct FixedFailure : AnalysisException {
    explicit FixedFailure(Plan value) : AnalysisException("FIXED_FAILURE","XX000",{},Origin{},"fixed failure"),token(CurrentAccess::get().export_root(value)) {}
    explicit FixedFailure(PlanningFailureHandle handle) : AnalysisException(handle),token(handle.plan()) {}
    bool is_exact_failure_source() const noexcept override {return typeid(*this)==typeid(FixedFailure);}
    PlanningFailure::Ptr capture_into(PlanningOwnerAccess &access) const override {
        auto source=capture_exact<FixedFailure>(access);
        return PlanningFailure::with_plan(access,source,access.borrow(token),{PlanningFailureKind::ExtendedAnalysis,+[](PlanningFailureHandle handle){throw FixedFailure(std::move(handle));}});
    }
    lemo::execution::PlanningRoot<const LogicalPlan> token;
};
struct SingleFailure : AnalysisException {
    SingleFailure() : AnalysisException("SINGLE_FAILURE","XX000",{},Origin{},"single failure") {}
    explicit SingleFailure(PlanningFailureHandle handle) : AnalysisException(std::move(handle)) {}
    bool is_exact_failure_source() const noexcept override {return typeid(*this)==typeid(SingleFailure);}
    PlanningFailure::Ptr capture_into(PlanningOwnerAccess &access) const override {return capture_exact<SingleFailure>(access);}
};
void routing_and_state() {
    auto old = make<AnalyzerBridgeState>();
    AnalysisContext::get()->set_single_pass_resolver_bridge_state(old);
    for (int route = 0; route != 5; ++route) {
        Fixture f;
        auto settings = f.dual();
        settings.dual_run_enabled = route >= 2;
        settings.single_pass_resolver_enabled = route == 1 || route == 3 || route == 4;
        if (route == 2 || route == 4) f.guard->set_accepted(false);
        const bool dual = route == 3, single_only = route == 1 || route == 4;
        f.legacy->set_execution(closure<AnalyzerProbe::Execution>(std::make_tuple(f.state,dual),[](PlanningOwnerAccess &access,const std::tuple<State,bool> &captured,const Plan &, const QueryPlanningTracker &) {
            check(bool(AnalysisContext::get()->get_single_pass_resolver_bridge_state()) == std::get<1>(captured), "only selected dual run installs bridge");
            return std::get<0>(captured)->fixed();
        }));
        f.resolver->set_body(closure<ResolverProbe::Body>(std::make_tuple(f.state,dual),[](PlanningOwnerAccess &access,const std::tuple<State,bool> &captured,const Plan &, Bridge bridge) {
            check(bool(bridge) == std::get<1>(captured) && AnalysisContext::get()->get_single_pass_resolver_bridge_state() == bridge,
                  "runner consumes selected context bridge");
            return std::get<0>(captured)->single();
        }));
        auto hybrid=make<HybridAnalyzer>(f.legacy, f.guard, f.resolver, f.checks(), true, settings);
        const auto result = hybrid->apply(one_row(), *f.tracker);
        check(result == (single_only ? f.state->processed() : f.state->fixed()),
              "dual has priority over solo; single route returns post-processed result");
        check(f.legacy->executions() == (single_only ? 0 : 1) && f.resolver->calls() == ((dual || single_only) ? 1 : 0), "only selected analyzers run");
        check(f.guard->calls() == (settings.dual_run_enabled ? 1 : 0), "solo and normal paths do not invoke guard");
        check(hybrid->get_fixed_point_resolution_duration().has_value() == dual && hybrid->get_single_pass_resolution_duration().has_value() == dual,
              "only successful dual-run attempts publish timings");
        check(AnalysisContext::get()->get_single_pass_resolver_bridge_state() == old, "previous bridge restored after each route");
    }
    for (bool testing : {false, true}) {
        Fixture f;
        HybridAnalyzerSettings settings; settings.dual_run_enabled = true; settings.resolver_runner.rule_executor.testing = testing;
        f.legacy->set_execution(closure<AnalyzerProbe::Execution>(std::make_tuple(f.state,testing),[](PlanningOwnerAccess &access,const std::tuple<State,bool> &captured,const Plan &, const QueryPlanningTracker &) {
            check(bool(AnalysisContext::get()->get_single_pass_resolver_bridge_state()) == std::get<1>(captured), "bridging default follows source isTesting fact");
            return std::get<0>(captured)->fixed();
        }));
        auto hybrid=make<HybridAnalyzer>(f.legacy, f.guard, f.resolver, f.checks(), true, settings);
        const auto result = hybrid->apply(one_row(), *f.tracker);
        check(result == (testing ? f.state->processed() : f.state->fixed()), "dual result default follows isTesting");
    }
    Fixture f;
    f.guard->set_body(closure<Guard::Body>(std::tuple<>{},[](PlanningOwnerAccess &access,const std::tuple<> &captured) { throw std::domain_error("guard failure"); }));
    auto hybrid=make<HybridAnalyzer>(f.legacy, f.guard, f.resolver, f.checks(), true, f.dual());
    try { hybrid->apply(one_row(), *f.tracker); throw std::runtime_error("guard failure swallowed"); }
    catch (const std::domain_error &) {}
    check(f.legacy->executions() == 0 && f.resolver->calls() == 0 &&
          AnalysisContext::get()->get_single_pass_resolver_bridge_state() == old, "guard error occurs before bridge replacement");
    AnalysisContext::get()->set_single_pass_resolver_bridge_state({});
}
void failure_precedence_and_cause() {
    auto old = make<AnalyzerBridgeState>();
    AnalysisContext::get()->set_single_pass_resolver_bridge_state(old);
    for (bool fixed_failed : {false, true}) for (bool single_failed : {false, true}) {
        Fixture f;
        Plan token = one_row();
        if (fixed_failed) f.legacy->set_execution(closure<AnalyzerProbe::Execution>(token,[](PlanningOwnerAccess &access,const Plan &captured,const Plan &, const QueryPlanningTracker &) -> Plan { throw FixedFailure(captured); }));
        if (single_failed) f.resolver->set_body(closure<ResolverProbe::Body>(std::tuple<>{},[](PlanningOwnerAccess &access,const std::tuple<> &captured,const Plan &, Bridge) -> Plan { throw SingleFailure(); }));
        auto hybrid=make<HybridAnalyzer>(f.legacy, f.guard, f.resolver, f.checks(), true, f.dual());
        try {
            auto result = hybrid->apply(one_row(), *f.tracker);
            check(!fixed_failed && !single_failed && result == f.state->fixed(), "only two successes return normally");
        } catch (const FixedFailure &e) {
            check(fixed_failed && single_failed && local(e.token) == token, "both fail rethrows original fixed-point dynamic error");
        } catch (const SingleFailure &) {
            check(!fixed_failed && single_failed, "single failure propagated when fixed succeeds");
        } catch (const ExtendedAnalysisException &e) {
            check(fixed_failed && !single_failed && e.condition == "HYBRID_ANALYZER_EXCEPTION.FIXED_POINT_FAILED_SINGLE_PASS_SUCCEEDED" &&
                  e.sql_state == "XX000" && local(e.plan()) == f.state->processed() && e.parameters.at("singlePassOutput") == f.state->processed()->tree_string() && bool(e.cause),
                  "fixed failure/single success attaches single output, plan and original cause");
            try { e.cause.rethrow(); }
            catch (const FixedFailure &original) { check(local(original.token) == token, "cause retains original identity"); }
            ExtendedAnalysisException again(e, f.state->single());
            check(again.cause.identity() == e.cause.identity(), "annotation preserves cause on rewrapping");
        }
        check(f.legacy->executions() == 1 && f.resolver->calls() == 1, "ordinary fixed failure still runs single analysis");
        check(hybrid->get_fixed_point_resolution_duration().has_value() == !fixed_failed &&
              hybrid->get_single_pass_resolution_duration().has_value() == !single_failed, "failed attempt never publishes success duration");
        check(AnalysisContext::get()->get_single_pass_resolver_bridge_state() == old, "bridge restored through every arbitration failure");
    }
    for (bool supported_check : {false, true}) {
        Fixture f;
        f.guard->set_accepted(false);
        f.resolver->set_body(closure<ResolverProbe::Body>(std::tuple<>{},[](PlanningOwnerAccess &access,const std::tuple<> &captured,const Plan &, Bridge) -> Plan { throw ExplicitlyUnsupportedResolverFeature("fixture feature"); }));
        auto hybrid=make<HybridAnalyzer>(f.legacy, f.guard, f.resolver, f.checks(), supported_check, f.dual());
        if (supported_check) {
            // Let the actual source fallback branch run; a rejecting guard normally avoids dual run.
            f.guard->set_accepted(true);
            check(hybrid->apply(one_row(), *f.tracker) == f.state->fixed(), "only explicit unsupported feature may fall back");
        } else {
            try { hybrid->apply(one_row(), *f.tracker); throw std::runtime_error("unsupported error masked with checks disabled"); }
            catch (const ExplicitlyUnsupportedResolverFeature &) {}
            check(f.guard->calls() == 0, "disabled feature check bypasses guard and disables unsupported fallback");
        }
    }
    Fixture gap;
    gap.resolver->set_body(closure<ResolverProbe::Body>(std::tuple<>{},[](PlanningOwnerAccess &access,const std::tuple<> &captured,const Plan &, Bridge) -> Plan { throw UnsupportedAnalysisPath("native gap"); }));
    auto hybrid=make<HybridAnalyzer>(gap.legacy, gap.guard, gap.resolver, gap.checks(), true, gap.dual());
    try { hybrid->apply(one_row(), *gap.tracker); throw std::runtime_error("unported native path became fallback"); }
    catch (const UnsupportedAnalysisPath &) {}
    AnalysisContext::get()->set_single_pass_resolver_bridge_state({});
}
void fatal_and_interruption() {
    auto old = make<AnalyzerBridgeState>();
    AnalysisContext::get()->set_single_pass_resolver_bridge_state(old);
    for (int error = 0; error != 3; ++error) {
        Fixture f;
        f.legacy->set_execution(closure<AnalyzerProbe::Execution>(error,[](PlanningOwnerAccess &access,const int &captured,const Plan &, const QueryPlanningTracker &) -> Plan {
            if (captured == 0) throw std::bad_alloc();
            if (captured == 1) throw lemo::Cancelled();
            throw 17;
        }));
        auto hybrid=make<HybridAnalyzer>(f.legacy, f.guard, f.resolver, f.checks(), true, f.dual());
        bool propagated = false;
        try { hybrid->apply(one_row(), *f.tracker); }
        catch (const std::bad_alloc &) { propagated = error == 0; }
        catch (const lemo::Cancelled &) { propagated = error == 1; }
        catch (int token) { propagated = error == 2 && token == 17; }
        check(propagated && f.resolver->calls() == 0, "fatal/interruption/control flow do not enter second analyzer");
        check(AnalysisContext::get()->get_single_pass_resolver_bridge_state() == old, "fatal unwind restores bridge");
    }
    Fixture f;
    f.legacy->set_execution(closure<AnalyzerProbe::Execution>(std::tuple<>{},[](PlanningOwnerAccess &access,const std::tuple<> &captured,const Plan &, const QueryPlanningTracker &) -> Plan { throw FixedFailure(one_row()); }));
    f.resolver->set_body(closure<ResolverProbe::Body>(std::tuple<>{},[](PlanningOwnerAccess &access,const std::tuple<> &captured,const Plan &, Bridge) -> Plan { throw lemo::Cancelled(); }));
    auto hybrid=make<HybridAnalyzer>(f.legacy, f.guard, f.resolver, f.checks(), true, f.dual());
    try { hybrid->apply(one_row(), *f.tracker); throw std::runtime_error("single cancellation masked by fixed failure"); }
    catch (const lemo::Cancelled &) {}
    check(AnalysisContext::get()->get_single_pass_resolver_bridge_state() == old, "single cancellation restores bridge");
    AnalysisContext::get()->set_single_pass_resolver_bridge_state({});
}
void comparison_and_timing() {
    for (int difference = 0; difference != 6; ++difference) {
        Fixture f;
        auto metadata = MetadataBuilder().put("comment", std::string("integer")).build();
        const auto make_output = [&](bool other) -> Plan {
            if (difference == 5) {
                const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
                auto field = make<AttributeReference>("x", type, true);
                return make<LocalRelation>(LogicalPlan::Attributes{
                    field->with_type_annotations(TypeAnnotations::collection(type, !other))});
            }
            const auto name = other && difference == 0 ? "different" : "x";
            const auto type = other && difference == 1 ? duckdb::LogicalType::BIGINT : duckdb::LogicalType::INTEGER;
            return make<LocalRelation>(LogicalPlan::Attributes{make<AttributeReference>(name, type,
                !(other && difference == 2), other && difference == 3 ? metadata : Metadata{})});
        };
        f.state->set_fixed(difference == 4 ? Plan(project(1)) : make_output(false));
        f.state->set_single(difference == 4 ? Plan(project(2)) : make_output(true));
        auto hybrid=make<HybridAnalyzer>(f.legacy, f.guard, f.resolver, f.checks(), true, f.dual());
        try { hybrid->apply(one_row(), *f.tracker); throw std::runtime_error("mismatch accepted"); }
        catch (const AnalysisException &e) {
            const std::string expected = difference == 4 ? "LOGICAL_PLAN_COMPARISON_MISMATCH" : "OUTPUT_SCHEMA_COMPARISON_MISMATCH";
            check(e.condition == "HYBRID_ANALYZER_EXCEPTION." + expected && e.sql_state == "XX000", "schema comparison precedes normalized plan comparison");
            if (difference == 3) check(e.parameters.at("singlePassOutputSchema") == "(x,INTEGER,true,{\"comment\":\"integer\"})", "schema diagnostic preserves metadata");
        }
        check(hybrid->get_fixed_point_resolution_duration() && hybrid->get_single_pass_resolution_duration(), "comparison failure does not erase successful resolution timings");
    }
    Fixture f;
    auto hybrid=make<HybridAnalyzer>(f.legacy, f.guard, f.resolver, f.checks(), true, f.dual());
    check(hybrid->apply(one_row(), *f.tracker) == f.state->fixed(), "NormalizePlan ignores fresh ExprIds for equal results");
    const auto old_fixed = hybrid->get_fixed_point_resolution_duration(), old_single = hybrid->get_single_pass_resolution_duration();
    f.legacy->set_execution(closure<AnalyzerProbe::Execution>(std::tuple<>{},[](PlanningOwnerAccess &access,const std::tuple<> &captured,const Plan &, const QueryPlanningTracker &) -> Plan { throw FixedFailure(one_row()); }));
    f.resolver->set_body(closure<ResolverProbe::Body>(std::tuple<>{},[](PlanningOwnerAccess &access,const std::tuple<> &captured,const Plan &, Bridge) -> Plan { throw SingleFailure(); }));
    try { hybrid->apply(one_row(), *f.tracker); throw std::runtime_error("repeated failed resolution returned normally"); } catch (const FixedFailure &) {}
    check(hybrid->get_fixed_point_resolution_duration() == old_fixed && hybrid->get_single_pass_resolution_duration() == old_single,
          "source timing fields are not reset or replaced by failed attempts");
}
void testing_defaults_and_checked_cause() {
    for (bool testing : {false, true}) {
        Fixture f;
        HybridAnalyzerSettings settings;
        settings.dual_run_enabled = true;
        settings.resolver_runner.rule_executor.testing = testing;
        f.resolver->set_body(closure<ResolverProbe::Body>(std::make_tuple(f.state,testing),[](PlanningOwnerAccess &access,const std::tuple<State,bool> &captured,const Plan &, Bridge bridge) {
            check(bool(bridge) == std::get<1>(captured), "relation bridging source default follows testing fact"); return std::get<0>(captured)->single();
        }));
        auto hybrid=make<HybridAnalyzer>(f.legacy, f.guard, f.resolver, f.checks(), true, settings);
        auto result = hybrid->apply(one_row(), *f.tracker);
        check(result == (testing ? f.state->processed() : f.state->fixed()), "dual return source default follows testing fact");
    }
    Fixture f;
    Plan token = one_row();
    auto access=CurrentAccess::get();
    PlanningFailure::Ptr cause;try { throw FixedFailure(token); } catch (...) { cause=PlanningFailure::capture(access,std::current_exception()); }
    f.legacy->set_checking(closure<AnalyzerProbe::Checking>(cause,[](PlanningOwnerAccess &access,const PlanningFailure::Ptr &captured,const Plan &) {
        throw AnalysisException("CHECK_FAILED", "42601", {}, Origin{}, "check failed", PlanningFailure::export_handle(access,captured));
    }));
    auto hybrid=make<HybridAnalyzer>(f.legacy, f.guard, f.resolver, f.checks(), true, f.dual());
    try { hybrid->apply(one_row(), *f.tracker); throw std::runtime_error("fixed check failure lost"); }
    catch (const ExtendedAnalysisException &outer) {
        check(outer.condition == "HYBRID_ANALYZER_EXCEPTION.FIXED_POINT_FAILED_SINGLE_PASS_SUCCEEDED" && bool(outer.cause), "fixed CheckAnalysis failure enters dual arbitration");
        try { outer.cause.rethrow(); }
        catch (const ExtendedAnalysisException &checked) {
            check(checked.condition == "CHECK_FAILED" && checked.cause.identity() == cause->identity(), "real CheckAnalysis annotation preserves existing cause chain");
        }
    }
    check(!f.state->fixed()->analyzed(), "failed fixed check never marks analyzed");
}
void nested_bridge_real_resolver_and_tracker() {
    Fixture f;
    auto outer_tracker=make<QueryPlanningTracker>();
    auto old=make<AnalyzerBridgeState>();
    AnalysisContext::get()->set_single_pass_resolver_bridge_state(old);
    auto relation=make<UnresolvedRelation>(std::vector<std::string>{"t"});
    auto x=make<AttributeReference>("x",duckdb::LogicalType::INTEGER,true);
    auto metadata=make<LocalRelation>(LogicalPlan::Attributes{x});
    auto input=make<Project>(Project::ProjectList{make<UnresolvedAttribute>(std::vector<std::string>{"x"})},relation);
    Plan fixed=make<Project>(Project::ProjectList{x},metadata);
    using ExecutionCaptures=std::tuple<State,Bridge,PlanningBorrow<const UnresolvedRelation>,Plan,Plan>;
    f.legacy->set_execution(closure<AnalyzerProbe::Execution>(ExecutionCaptures{f.state,old,relation,metadata,fixed},
        [](PlanningOwnerAccess &,const ExecutionCaptures &c,const Plan &,const QueryPlanningTracker &) {
            auto state=std::get<0>(c);auto selected=AnalysisContext::get()->get_single_pass_resolver_bridge_state();
            state->set_selected(selected);
            check(selected && selected!=std::get<1>(c) && selected->relations_with_resolved_metadata().empty(),"new dual bridge, not previous invocation cache");
            Fixture nested;
            HybridAnalyzerSettings solo;solo.single_pass_resolver_enabled=true;
            nested.resolver->set_body(closure<ResolverProbe::Body>(nested.state,[](PlanningOwnerAccess &,const State &s,const Plan &,Bridge bridge) {
                check(!bridge && !AnalysisContext::get()->get_single_pass_resolver_bridge_state(),"nested solo clears outer bridge");return s->single();
            }));
            auto inner=make<HybridAnalyzer>(nested.legacy,nested.guard,nested.resolver,std::vector<CheckAnalysis::ExtendedCheck>{},true,solo);
            inner->apply(one_row(),*nested.tracker);
            check(AnalysisContext::get()->get_single_pass_resolver_bridge_state()==selected,"nested invocation restores exact outer bridge");
            selected->insert_or_assign(std::get<2>(c),std::get<3>(c));
            state->event("fixed");return std::get<4>(c);
        }));
    using TrackerCaptures=std::tuple<State,QueryPlanningTracker::Ptr>;
    f.legacy->set_checking(closure<AnalyzerProbe::Checking>(TrackerCaptures{f.state,f.tracker},
        [](PlanningOwnerAccess &,const TrackerCaptures &c,const Plan &) {
            check(QueryPlanningTracker::get()==std::get<1>(c).operator->(),"fixed CheckAnalysis owns tracker scope");std::get<0>(c)->event("check");
        }));
    using ResolverCaptures=std::tuple<State,QueryPlanningTracker::Ptr,PlanningBorrow<const ResolverProbe>>;
    f.resolver->set_body(closure<ResolverProbe::Body>(ResolverCaptures{f.state,outer_tracker,f.resolver},
        [](PlanningOwnerAccess &,const ResolverCaptures &c,const Plan &plan,Bridge bridge) {
            check(bridge==std::get<0>(c)->selected() && QueryPlanningTracker::get()==std::get<1>(c).operator->(),"single runner sees published bridge with previous tracker restored");
            std::get<0>(c)->event("single");return std::get<2>(c)->Resolver::lookup_metadata_and_resolve(plan,bridge);
        }));
    QueryPlanningTracker::with_tracker(*outer_tracker,[&] {
        auto extra=closure<CheckAnalysis::ExtendedCheck>(f.state,[](PlanningOwnerAccess &,const State &state,const Plan &result) {
            check(result->resolved(),"extended checks see resolved result");state->event("extended");
        });
        auto hybrid=make<HybridAnalyzer>(f.legacy,make<ResolverGuard>(f.manager),f.resolver,std::vector<CheckAnalysis::ExtendedCheck>{extra},true,f.dual());
        check(hybrid->apply(input,*f.tracker)==fixed,"real bridge provider/Resolver/validator/cleanup result compares with fixed plan");
        check(QueryPlanningTracker::get()==outer_tracker.operator->(),"tracker restored after Hybrid");
    });
    check(f.state->events()==std::vector<std::string>{"fixed","check","single","extended"},"fixed execution and check precede real runner checks");
    check(fixed->analyzed() && !input->analyzed() && f.tracker->phases().empty(),"only fixed CheckAnalysis accepts its plan; Hybrid does not invent query phase notifications");
    check(AnalysisContext::get()->get_single_pass_resolver_bridge_state()==old,"real bridge handoff restores parent state");
    AnalysisContext::get()->set_single_pass_resolver_bridge_state({});
}
} // namespace

TEST(CatalystHybridAnalyzer, RoutingAndState) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        routing_and_state();
    });
}

TEST(CatalystHybridAnalyzer, FailurePrecedenceAndCause) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        failure_precedence_and_cause();
    });
}

TEST(CatalystHybridAnalyzer, FatalAndInterruption) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        fatal_and_interruption();
    });
}

TEST(CatalystHybridAnalyzer, ComparisonAndTiming) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        comparison_and_timing();
    });
}

TEST(CatalystHybridAnalyzer, TestingDefaultsAndCheckedCause) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        testing_defaults_and_checked_cause();
    });
}

TEST(CatalystHybridAnalyzer, NestedBridgeRealResolverAndTracker) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        nested_bridge_real_resolver_and_tracker();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
