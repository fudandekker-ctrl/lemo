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
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/resolver/analyzer_bridge_state.hpp"
#include "cspark/catalyst/analysis/resolver/resolver_extension.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
#include <type_traits>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool b, const char *s) { if (!b) throw std::runtime_error(s); }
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
auto input() { return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(
    std::make_shared<Literal>(duckdb::Value::INTEGER(1)), "x")}, std::make_shared<OneRowRelation>()); }
class ProbeRule final : public Rule<LogicalPlan> {
public:
    ProbeRule() : Rule("AnalyzerHybridEntryProbe") {}
    Ptr apply(const Ptr &p) const override { ++calls; if (body) body(); return p; }
    mutable size_t calls = 0;
    std::function<void()> body;
};
// Explicit rule/check fixture. No default Analyzer batches or native SQL support.
class EntryAnalyzer final : public Analyzer {
public:
    EntryAnalyzer(std::shared_ptr<CatalogManager> manager, AnalyzerSettings settings = {})
        : Analyzer(std::move(manager), settings), rule(std::make_shared<ProbeRule>()) {}
    void check_analysis0(const Ptr &) const override {
        ++checks;
        check(AnalysisHelperContext::in_analyzer() > 0, "check is inside source Analyzer scope");
        if (expected_tracker) check(QueryPlanningTracker::get() == expected_tracker, "check receives tracked fixed-point scope");
    }
    std::vector<std::shared_ptr<const ResolverExtension>> single_pass_resolver_extensions() const override { ++extension_reads; return extensions; }
    std::vector<std::shared_ptr<const ResolverExtension>> single_pass_metadata_resolver_extensions() const override { ++metadata_extension_reads; return {}; }
    std::shared_ptr<ProbeRule> rule;
    std::vector<std::shared_ptr<const ResolverExtension>> extensions;
    QueryPlanningTracker *expected_tracker = nullptr;
    mutable size_t checks = 0, extension_reads = 0, metadata_extension_reads = 0;
protected:
    bool is_view(const std::vector<std::string> &) const override { return false; }
    std::vector<Batch> batches() const override { return {{"EntryProbe", once, {rule}}}; }
};
class Extension final : public ResolverExtension {
public:
    std::optional<Plan> resolve_operator(const Plan &p, LogicalPlanResolver &) const override {
        if (!dynamic_cast<const Repartition *>(p.get())) return {};
        ++calls;
        check(AnalysisHelperContext::in_analyzer() > 0, "new Resolver receives source analyzer scope and extensions");
        return std::make_shared<OneRowRelation>();
    }
    std::string name() const override { return "EntryExtensionFixture"; }
    mutable size_t calls = 0;
};
void analyzed_shortcut() {
    static_assert(std::is_abstract_v<Analyzer>, "missing batches/check body must prevent construction");
    EntryAnalyzer analyzer({});
    QueryPlanningTracker tracker;
    auto plan = input(); plan->set_analyzed();
    const auto depth = AnalysisHelperContext::in_analyzer();
    check(analyzer.execute_and_check(plan, tracker) == plan, "already analyzed returns original before catalog access");
    check(!analyzer.rule->calls && !analyzer.checks && !analyzer.extension_reads && !analyzer.metadata_extension_reads &&
          AnalysisHelperContext::in_analyzer() == depth && tracker.rules().empty(), "shortcut does not enter new analysis or tracker work");
}
void real_paths_and_scope() {
    AnalysisHelperContext::TestingScope testing(true);
    for (int mode = 0; mode != 3; ++mode) {
        AnalyzerSettings settings;
        settings.hybrid_analyzer.single_pass_resolver_enabled = mode == 1;
        settings.hybrid_analyzer.dual_run_enabled = mode == 2;
        settings.rule_executor.testing = true;
        QueryPlanningTracker tracker;
        EntryAnalyzer analyzer(catalog(), settings);
        analyzer.expected_tracker = &tracker;
        analyzer.rule->body = [&] {
            check(AnalysisHelperContext::in_analyzer() > 0 && QueryPlanningTracker::get() == &tracker,
                  "entry calls real tracked RuleExecutor in Analyzer scope");
        };
        const auto parent = AnalysisContext::get();
        auto result = analyzer.execute_and_check(input(), tracker);
        check(result->resolved() && analyzer.rule->calls == (mode == 1 ? 0 : 2) && analyzer.checks == (mode == 1 ? 0 : 1),
              "source Hybrid selects fixed/solo/dual paths through inherited entry");
        check(analyzer.extension_reads == 1 && analyzer.metadata_extension_reads == 1, "entry creates configured Resolver even for fixed route as source does");
        check(AnalysisHelperContext::in_analyzer() == 0 && AnalysisContext::get() == parent && !QueryPlanningTracker::get(),
              "entry restores analyzer depth, context and tracker");
        check(tracker.phases().empty(), "QueryExecution remains phase authority");
    }
}
void fresh_resolver_extensions_and_failure() {
    AnalyzerSettings solo; solo.hybrid_analyzer.single_pass_resolver_enabled = true;
    EntryAnalyzer analyzer(catalog(), solo);
    auto extension = std::make_shared<Extension>(); analyzer.extensions = {extension};
    QueryPlanningTracker tracker;
    for (int i = 0; i != 2; ++i) {
        auto result = analyzer.execute_and_check(std::make_shared<Repartition>(2, true, std::make_shared<OneRowRelation>()), tracker);
        check(dynamic_cast<const OneRowRelation *>(result.get()), "per-call Resolver consumes declared extensions");
    }
    check(extension->calls == 2 && analyzer.extension_reads == 2 && analyzer.metadata_extension_reads == 2 && !analyzer.rule->calls,
          "each call owns fresh Resolver/Guard/Hybrid instead of reusing one-shot state");
    EntryAnalyzer failing(catalog());
    failing.rule->body = [] { throw std::domain_error("rule failed"); };
    const auto context = AnalysisContext::get();
    auto bridge = std::make_shared<AnalyzerBridgeState>(); context->set_single_pass_resolver_bridge_state(bridge);
    auto plan = input();
    try { failing.execute_and_check(plan, tracker); throw std::runtime_error("rule failure lost"); }
    catch (const std::domain_error &) {}
    check(!plan->analyzed() && !failing.checks && AnalysisHelperContext::in_analyzer() == 0 &&
          AnalysisContext::get() == context && context->get_single_pass_resolver_bridge_state() == bridge && !QueryPlanningTracker::get(),
          "failure prevents acceptance and restores all entry scopes");
    context->set_single_pass_resolver_bridge_state({});
}
} // namespace
int main() { cspark::test::initialize_planner_conf();
    try { analyzed_shortcut(); real_paths_and_scope(); fresh_resolver_extensions_and_failure(); }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
