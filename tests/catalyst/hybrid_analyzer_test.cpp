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
#include "cspark/catalyst/analysis/resolver/hybrid_analyzer.hpp"
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/resolver/analyzer_bridge_state.hpp"
#include "cspark/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/common/cancelled.hpp"
#include "cspark/common/cancellation.hpp"
#include "cspark/common/cancellation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto one_row() { return std::make_shared<OneRowRelation>(); }
auto project(int value = 1) {
    return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(
        std::make_shared<Literal>(duckdb::Value::INTEGER(value)), "x")}, one_row());
}
class Plugin final : public CatalogPlugin {
public:
    void initialize(std::string, CaseInsensitiveStringMap) override {}
    std::string name() const override { return "spark_catalog"; }
};
class Session final : public SessionCatalog {
public:
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) override {}
    void set_current_database_with_name_check(const std::string &s, const std::function<void(const std::string &)> &f) override { f(s); }
};
auto catalog() { return std::make_shared<CatalogManager>(std::make_shared<Plugin>(), std::make_shared<Session>()); }
class Guard final : public ResolverGuard {
public:
    explicit Guard(std::shared_ptr<CatalogManager> catalog) : ResolverGuard(std::move(catalog)) {}
    bool apply(const Plan &) const override { ++calls; if (body) body(); return accepted; }
    mutable size_t calls = 0;
    bool accepted = true;
    std::function<void()> body;
};
class AnalyzerProbe final : public Analyzer {
public:
    explicit AnalyzerProbe(std::shared_ptr<CatalogManager> catalog) : Analyzer(std::move(catalog)) {}
    Ptr execute_and_track(const Ptr &plan, QueryPlanningTracker &tracker) const override {
        ++executions;
        if (execution) return execution(plan, tracker);
        throw std::logic_error("fixture execution unspecified");
    }
    void check_analysis0(const Ptr &plan) const override { ++checks; if (checking) checking(plan); }
    Ptr execute_and_check(const Ptr &, QueryPlanningTracker &) const override { throw UnsupportedAnalysisPath("test fixture, not default Analyzer"); }
    mutable size_t executions = 0, checks = 0;
    std::function<Ptr(const Ptr &, QueryPlanningTracker &)> execution;
    std::function<void(const Ptr &)> checking;
protected:
    bool is_view(const std::vector<std::string> &) const override { return false; }
    std::vector<Batch> batches() const override { throw std::logic_error("fixture has no default analyzer batches"); }
};
class ResolverProbe final : public Resolver {
public:
    using Ptr = LogicalPlan::Ptr;
    explicit ResolverProbe(std::shared_ptr<CatalogManager> catalog) : Resolver(std::move(catalog)) {}
    Ptr lookup_metadata_and_resolve(const Ptr &plan, std::shared_ptr<AnalyzerBridgeState> bridge = {}) override {
        ++calls;
        if (body) return body(plan, bridge);
        return Resolver::lookup_metadata_and_resolve(plan, std::move(bridge));
    }
    size_t calls = 0;
    std::function<Ptr(const Ptr &, std::shared_ptr<AnalyzerBridgeState>)> body;
};
struct Fixture {
    std::shared_ptr<CatalogManager> manager = catalog();
    std::shared_ptr<AnalyzerProbe> legacy = std::make_shared<AnalyzerProbe>(manager);
    std::shared_ptr<Guard> guard = std::make_shared<Guard>(manager);
    std::shared_ptr<ResolverProbe> resolver = std::make_shared<ResolverProbe>(manager);
    QueryPlanningTracker tracker;
    Plan fixed = project(), single = project(), processed;
    Fixture() {
        legacy->execution = [&](const Plan &, QueryPlanningTracker &) { return fixed; };
        resolver->body = [&](const Plan &, std::shared_ptr<AnalyzerBridgeState>) { return single; };
    }
    std::vector<CheckAnalysis::ExtendedCheck> checks() {
        return {[this](const Plan &result) { processed = result; }};
    }
    HybridAnalyzerSettings dual(bool bridge = true) {
        HybridAnalyzerSettings s; s.dual_run_enabled = true; s.relation_bridging_enabled = bridge; return s;
    }
};
struct FixedFailure : std::runtime_error {
    explicit FixedFailure(std::shared_ptr<int> token) : std::runtime_error("fixed failure"), token(std::move(token)) {}
    std::shared_ptr<int> token;
};
struct SingleFailure : std::runtime_error { SingleFailure() : std::runtime_error("single failure") {} };
void routing_and_state() {
    auto old = std::make_shared<AnalyzerBridgeState>();
    AnalysisContext::get()->set_single_pass_resolver_bridge_state(old);
    for (int route = 0; route != 5; ++route) {
        Fixture f;
        auto settings = f.dual();
        settings.dual_run_enabled = route >= 2;
        settings.single_pass_resolver_enabled = route == 1 || route == 3 || route == 4;
        if (route == 2 || route == 4) f.guard->accepted = false;
        const bool dual = route == 3, single_only = route == 1 || route == 4;
        f.legacy->execution = [&](const Plan &, QueryPlanningTracker &) {
            check(bool(AnalysisContext::get()->get_single_pass_resolver_bridge_state()) == dual, "only selected dual run installs bridge");
            return f.fixed;
        };
        f.resolver->body = [&](const Plan &, std::shared_ptr<AnalyzerBridgeState> bridge) {
            check(bool(bridge) == dual && AnalysisContext::get()->get_single_pass_resolver_bridge_state() == bridge,
                  "runner consumes selected context bridge");
            return f.single;
        };
        HybridAnalyzer hybrid(*f.legacy, f.guard, f.resolver, f.checks(), true, settings);
        const auto result = hybrid.apply(one_row(), f.tracker);
        check(result == (single_only ? f.processed : f.fixed),
              "dual has priority over solo; single route returns post-processed result");
        check(f.legacy->executions == (single_only ? 0 : 1) && f.resolver->calls == ((dual || single_only) ? 1 : 0), "only selected analyzers run");
        check(f.guard->calls == (settings.dual_run_enabled ? 1 : 0), "solo and normal paths do not invoke guard");
        check(hybrid.get_fixed_point_resolution_duration().has_value() == dual && hybrid.get_single_pass_resolution_duration().has_value() == dual,
              "only successful dual-run attempts publish timings");
        check(AnalysisContext::get()->get_single_pass_resolver_bridge_state() == old, "previous bridge restored after each route");
    }
    for (bool testing : {false, true}) {
        Fixture f;
        HybridAnalyzerSettings settings; settings.dual_run_enabled = true; settings.resolver_runner.rule_executor.testing = testing;
        f.legacy->execution = [&](const Plan &, QueryPlanningTracker &) {
            check(bool(AnalysisContext::get()->get_single_pass_resolver_bridge_state()) == testing, "bridging default follows source isTesting fact");
            return f.fixed;
        };
        HybridAnalyzer hybrid(*f.legacy, f.guard, f.resolver, f.checks(), true, settings);
        const auto result = hybrid.apply(one_row(), f.tracker);
        check(result == (testing ? f.processed : f.fixed), "dual result default follows isTesting");
    }
    Fixture f;
    f.guard->body = [] { throw std::domain_error("guard failure"); };
    HybridAnalyzer hybrid(*f.legacy, f.guard, f.resolver, f.checks(), true, f.dual());
    try { hybrid.apply(one_row(), f.tracker); throw std::runtime_error("guard failure swallowed"); }
    catch (const std::domain_error &) {}
    check(f.legacy->executions == 0 && f.resolver->calls == 0 &&
          AnalysisContext::get()->get_single_pass_resolver_bridge_state() == old, "guard error occurs before bridge replacement");
    AnalysisContext::get()->set_single_pass_resolver_bridge_state({});
}
void failure_precedence_and_cause() {
    auto old = std::make_shared<AnalyzerBridgeState>();
    AnalysisContext::get()->set_single_pass_resolver_bridge_state(old);
    for (bool fixed_failed : {false, true}) for (bool single_failed : {false, true}) {
        Fixture f;
        auto token = std::make_shared<int>(9);
        if (fixed_failed) f.legacy->execution = [token](const Plan &, QueryPlanningTracker &) -> Plan { throw FixedFailure(token); };
        if (single_failed) f.resolver->body = [](const Plan &, std::shared_ptr<AnalyzerBridgeState>) -> Plan { throw SingleFailure(); };
        HybridAnalyzer hybrid(*f.legacy, f.guard, f.resolver, f.checks(), true, f.dual());
        try {
            auto result = hybrid.apply(one_row(), f.tracker);
            check(!fixed_failed && !single_failed && result == f.fixed, "only two successes return normally");
        } catch (const FixedFailure &e) {
            check(fixed_failed && single_failed && e.token == token, "both fail rethrows original fixed-point dynamic error");
        } catch (const SingleFailure &) {
            check(!fixed_failed && single_failed, "single failure propagated when fixed succeeds");
        } catch (const ExtendedAnalysisException &e) {
            check(fixed_failed && !single_failed && e.condition == "HYBRID_ANALYZER_EXCEPTION.FIXED_POINT_FAILED_SINGLE_PASS_SUCCEEDED" &&
                  e.sql_state == "XX000" && e.plan() == f.processed && e.parameters.at("singlePassOutput") == f.processed->tree_string() && bool(e.cause),
                  "fixed failure/single success attaches single output, plan and original cause");
            try { std::rethrow_exception(e.cause); }
            catch (const FixedFailure &original) { check(original.token == token, "cause retains original identity"); }
            ExtendedAnalysisException again(e, f.single);
            check(again.cause == e.cause, "annotation preserves cause on rewrapping");
        }
        check(f.legacy->executions == 1 && f.resolver->calls == 1, "ordinary fixed failure still runs single analysis");
        check(hybrid.get_fixed_point_resolution_duration().has_value() == !fixed_failed &&
              hybrid.get_single_pass_resolution_duration().has_value() == !single_failed, "failed attempt never publishes success duration");
        check(AnalysisContext::get()->get_single_pass_resolver_bridge_state() == old, "bridge restored through every arbitration failure");
    }
    for (bool supported_check : {false, true}) {
        Fixture f;
        f.guard->accepted = false;
        f.resolver->body = [](const Plan &, std::shared_ptr<AnalyzerBridgeState>) -> Plan { throw ExplicitlyUnsupportedResolverFeature("fixture feature"); };
        HybridAnalyzer hybrid(*f.legacy, f.guard, f.resolver, f.checks(), supported_check, f.dual());
        if (supported_check) {
            // Let the actual source fallback branch run; a rejecting guard normally avoids dual run.
            f.guard->accepted = true;
            check(hybrid.apply(one_row(), f.tracker) == f.fixed, "only explicit unsupported feature may fall back");
        } else {
            try { hybrid.apply(one_row(), f.tracker); throw std::runtime_error("unsupported error masked with checks disabled"); }
            catch (const ExplicitlyUnsupportedResolverFeature &) {}
            check(f.guard->calls == 0, "disabled feature check bypasses guard and disables unsupported fallback");
        }
    }
    Fixture gap;
    gap.resolver->body = [](const Plan &, std::shared_ptr<AnalyzerBridgeState>) -> Plan { throw UnsupportedAnalysisPath("native gap"); };
    HybridAnalyzer hybrid(*gap.legacy, gap.guard, gap.resolver, gap.checks(), true, gap.dual());
    try { hybrid.apply(one_row(), gap.tracker); throw std::runtime_error("unported native path became fallback"); }
    catch (const UnsupportedAnalysisPath &) {}
    AnalysisContext::get()->set_single_pass_resolver_bridge_state({});
}
void fatal_and_interruption() {
    auto old = std::make_shared<AnalyzerBridgeState>();
    AnalysisContext::get()->set_single_pass_resolver_bridge_state(old);
    for (int error = 0; error != 3; ++error) {
        Fixture f;
        f.legacy->execution = [error](const Plan &, QueryPlanningTracker &) -> Plan {
            if (error == 0) throw std::bad_alloc();
            if (error == 1) throw cspark::Cancelled();
            throw 17;
        };
        HybridAnalyzer hybrid(*f.legacy, f.guard, f.resolver, f.checks(), true, f.dual());
        bool propagated = false;
        try { hybrid.apply(one_row(), f.tracker); }
        catch (const std::bad_alloc &) { propagated = error == 0; }
        catch (const cspark::Cancelled &) { propagated = error == 1; }
        catch (int token) { propagated = error == 2 && token == 17; }
        check(propagated && f.resolver->calls == 0, "fatal/interruption/control flow do not enter second analyzer");
        check(AnalysisContext::get()->get_single_pass_resolver_bridge_state() == old, "fatal unwind restores bridge");
    }
    Fixture f;
    f.legacy->execution = [](const Plan &, QueryPlanningTracker &) -> Plan { throw FixedFailure(std::make_shared<int>(1)); };
    f.resolver->body = [](const Plan &, std::shared_ptr<AnalyzerBridgeState>) -> Plan { throw cspark::Cancelled(); };
    HybridAnalyzer hybrid(*f.legacy, f.guard, f.resolver, f.checks(), true, f.dual());
    try { hybrid.apply(one_row(), f.tracker); throw std::runtime_error("single cancellation masked by fixed failure"); }
    catch (const cspark::Cancelled &) {}
    check(AnalysisContext::get()->get_single_pass_resolver_bridge_state() == old, "single cancellation restores bridge");
    AnalysisContext::get()->set_single_pass_resolver_bridge_state({});
}
void comparison_and_timing() {
    for (int difference = 0; difference != 6; ++difference) {
        Fixture f;
        auto metadata = MetadataBuilder().put("comment", std::string("integer")).build();
        const auto make = [&](bool other) -> Plan {
            if (difference == 5) {
                const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
                auto field = std::make_shared<AttributeReference>("x", type, true);
                return std::make_shared<LocalRelation>(LogicalPlan::Attributes{
                    field->with_type_annotations(TypeAnnotations::collection(type, !other))});
            }
            const auto name = other && difference == 0 ? "different" : "x";
            const auto type = other && difference == 1 ? duckdb::LogicalType::BIGINT : duckdb::LogicalType::INTEGER;
            return std::make_shared<LocalRelation>(LogicalPlan::Attributes{std::make_shared<AttributeReference>(name, type,
                !(other && difference == 2), other && difference == 3 ? metadata : Metadata{})});
        };
        f.fixed = difference == 4 ? Plan(project(1)) : make(false);
        f.single = difference == 4 ? Plan(project(2)) : make(true);
        HybridAnalyzer hybrid(*f.legacy, f.guard, f.resolver, f.checks(), true, f.dual());
        try { hybrid.apply(one_row(), f.tracker); throw std::runtime_error("mismatch accepted"); }
        catch (const AnalysisException &e) {
            const std::string expected = difference == 4 ? "LOGICAL_PLAN_COMPARISON_MISMATCH" : "OUTPUT_SCHEMA_COMPARISON_MISMATCH";
            check(e.condition == "HYBRID_ANALYZER_EXCEPTION." + expected && e.sql_state == "XX000", "schema comparison precedes normalized plan comparison");
            if (difference == 3) check(e.parameters.at("singlePassOutputSchema") == "(x,INTEGER,true,{\"comment\":\"integer\"})", "schema diagnostic preserves metadata");
        }
        check(hybrid.get_fixed_point_resolution_duration() && hybrid.get_single_pass_resolution_duration(), "comparison failure does not erase successful resolution timings");
    }
    Fixture f;
    HybridAnalyzer hybrid(*f.legacy, f.guard, f.resolver, f.checks(), true, f.dual());
    check(hybrid.apply(one_row(), f.tracker) == f.fixed, "NormalizePlan ignores fresh ExprIds for equal results");
    const auto old_fixed = hybrid.get_fixed_point_resolution_duration(), old_single = hybrid.get_single_pass_resolution_duration();
    f.legacy->execution = [](const Plan &, QueryPlanningTracker &) -> Plan { throw FixedFailure(std::make_shared<int>(1)); };
    f.resolver->body = [](const Plan &, std::shared_ptr<AnalyzerBridgeState>) -> Plan { throw SingleFailure(); };
    try { hybrid.apply(one_row(), f.tracker); } catch (const FixedFailure &) {}
    check(hybrid.get_fixed_point_resolution_duration() == old_fixed && hybrid.get_single_pass_resolution_duration() == old_single,
          "source timing fields are not reset or replaced by failed attempts");
}
void testing_defaults_and_checked_cause() {
    for (bool testing : {false, true}) {
        Fixture f;
        HybridAnalyzerSettings settings;
        settings.dual_run_enabled = true;
        settings.resolver_runner.rule_executor.testing = testing;
        f.resolver->body = [&](const Plan &, std::shared_ptr<AnalyzerBridgeState> bridge) {
            check(bool(bridge) == testing, "relation bridging source default follows testing fact"); return f.single;
        };
        HybridAnalyzer hybrid(*f.legacy, f.guard, f.resolver, f.checks(), true, settings);
        auto result = hybrid.apply(one_row(), f.tracker);
        check(result == (testing ? f.processed : f.fixed), "dual return source default follows testing fact");
    }
    Fixture f;
    auto token = std::make_shared<int>(31);
    auto cause = std::make_exception_ptr(FixedFailure(token));
    f.legacy->checking = [cause](const Plan &) {
        throw AnalysisException("CHECK_FAILED", "42601", {}, Origin{}, "check failed", cause);
    };
    HybridAnalyzer hybrid(*f.legacy, f.guard, f.resolver, f.checks(), true, f.dual());
    try { hybrid.apply(one_row(), f.tracker); throw std::runtime_error("fixed check failure lost"); }
    catch (const ExtendedAnalysisException &outer) {
        check(outer.condition == "HYBRID_ANALYZER_EXCEPTION.FIXED_POINT_FAILED_SINGLE_PASS_SUCCEEDED" && bool(outer.cause), "fixed CheckAnalysis failure enters dual arbitration");
        try { std::rethrow_exception(outer.cause); }
        catch (const ExtendedAnalysisException &checked) {
            check(checked.condition == "CHECK_FAILED" && checked.cause == cause, "real CheckAnalysis annotation preserves existing cause chain");
        }
    }
    check(!f.fixed->analyzed(), "failed fixed check never marks analyzed");
}
void nested_bridge_real_resolver_and_tracker() {
    Fixture f;
    QueryPlanningTracker outer_tracker;
    auto old = std::make_shared<AnalyzerBridgeState>();
    AnalysisContext::get()->set_single_pass_resolver_bridge_state(old);
    auto relation = std::make_shared<UnresolvedRelation>(std::vector<std::string>{"t"});
    auto x = std::make_shared<AttributeReference>("x", duckdb::LogicalType::INTEGER, true);
    auto metadata = std::make_shared<LocalRelation>(LogicalPlan::Attributes{x});
    auto input = std::make_shared<Project>(Project::ProjectList{std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"x"})}, relation);
    Plan fixed = std::make_shared<Project>(Project::ProjectList{x}, metadata);
    std::shared_ptr<AnalyzerBridgeState> selected;
    std::vector<std::string> events;
    f.legacy->execution = [&](const Plan &, QueryPlanningTracker &) {
        selected = AnalysisContext::get()->get_single_pass_resolver_bridge_state();
        check(selected && selected != old && selected->relations_with_resolved_metadata.empty(), "new dual bridge, not previous invocation cache");
        Fixture nested;
        HybridAnalyzerSettings solo; solo.single_pass_resolver_enabled = true;
        nested.resolver->body = [&](const Plan &, std::shared_ptr<AnalyzerBridgeState> bridge) {
            check(!bridge && !AnalysisContext::get()->get_single_pass_resolver_bridge_state(), "nested solo clears outer bridge"); return nested.single;
        };
        HybridAnalyzer inner(*nested.legacy, nested.guard, nested.resolver, {}, true, solo);
        inner.apply(one_row(), nested.tracker);
        check(AnalysisContext::get()->get_single_pass_resolver_bridge_state() == selected, "nested invocation restores exact outer bridge");
        selected->relations_with_resolved_metadata.emplace(relation, metadata);
        events.push_back("fixed"); return fixed;
    };
    f.legacy->checking = [&](const Plan &) { check(QueryPlanningTracker::get() == &f.tracker, "fixed CheckAnalysis owns tracker scope"); events.push_back("check"); };
    f.resolver->body = [&](const Plan &plan, std::shared_ptr<AnalyzerBridgeState> bridge) {
        check(bridge == selected && QueryPlanningTracker::get() == &outer_tracker, "single runner sees published bridge with previous tracker restored");
        events.push_back("single"); return f.resolver->Resolver::lookup_metadata_and_resolve(plan, bridge);
    };
    QueryPlanningTracker::with_tracker(outer_tracker, [&] {
        HybridAnalyzer hybrid(*f.legacy, std::make_shared<ResolverGuard>(f.manager), f.resolver,
            {[&](const Plan &result) { check(result->resolved(), "extended checks see resolved result"); events.push_back("extended"); }}, true, f.dual());
        check(hybrid.apply(input, f.tracker) == fixed, "real bridge provider/Resolver/validator/cleanup result compares with fixed plan");
        check(QueryPlanningTracker::get() == &outer_tracker, "tracker restored after Hybrid");
    });
    check(events == std::vector<std::string>{"fixed", "check", "single", "extended"}, "fixed execution and check precede real runner checks");
    check(fixed->analyzed() && !input->analyzed() && f.tracker.phases().empty(), "only fixed CheckAnalysis accepts its plan; Hybrid does not invent query phase notifications");
    check(AnalysisContext::get()->get_single_pass_resolver_bridge_state() == old, "real bridge handoff restores parent state");
    AnalysisContext::get()->set_single_pass_resolver_bridge_state({});
}
} // namespace
int main() { cspark::test::initialize_planner_conf();
    try {
        routing_and_state(); failure_precedence_and_cause(); fatal_and_interruption(); comparison_and_timing();
        testing_defaults_and_checked_cause(); nested_bridge_real_resolver_and_tracker();
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
