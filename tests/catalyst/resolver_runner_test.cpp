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
#include "cspark/catalyst/analysis/resolver/resolver_runner.hpp"
#include "cspark/catalyst/analysis/resolver/analyzer_bridge_state.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Plugin final : public CatalogPlugin {
public:
    void initialize(std::string name, CaseInsensitiveStringMap) override { name_ = std::move(name); }
    std::string name() const override { return name_; }
private:
    std::string name_;
};
class Session final : public SessionCatalog {
public:
    std::string get_current_database() const override { return database_; }
    void set_current_database(const std::string &name) override { database_ = name; }
    void set_current_database_with_name_check(const std::string &name,
        const std::function<void(const std::string &)> &check_name) override { check_name(name); database_ = name; }
private:
    std::string database_ = "default";
};
auto catalog() {
    auto plugin = std::make_shared<Plugin>(); plugin->initialize("spark_catalog", CaseInsensitiveStringMap{});
    return std::make_shared<CatalogManager>(plugin, std::make_shared<Session>());
}
auto nested_project(Plan input) {
    auto literal = std::make_shared<Literal>(duckdb::Value::INTEGER(7));
    auto inner = std::make_shared<Alias>(literal, "inner");
    auto outer = std::make_shared<Alias>(inner, "outer");
    return std::make_shared<Project>(Project::ProjectList{outer}, std::move(input));
}
bool clean_project(const Plan &plan) {
    auto project = std::dynamic_pointer_cast<const Project>(plan);
    if (!project || project->project_list().size() != 1) return false;
    auto outer = std::dynamic_pointer_cast<const Alias>(project->project_list()[0]);
    return outer && outer->name() == "outer" && dynamic_cast<const Literal *>(outer->child().get());
}
void context_cleanup_and_checks() {
    auto relation = std::make_shared<UnresolvedRelation>(std::vector<std::string>{"table"});
    auto bridge = std::make_shared<AnalyzerBridgeState>();
    bridge->relations_with_resolved_metadata.emplace(relation, std::make_shared<OneRowRelation>());
    auto input = nested_project(relation);
    auto current_catalog = catalog();
    auto resolver = std::make_shared<Resolver>(current_catalog);
    std::vector<std::string> events;
    std::vector<int> checks;
    Plan observed;
    ResolverRunnerSettings settings;
    settings.rule_executor.testing = true;
    settings.rule_executor.plan_change_log.sink = [&](PlanChangeLogLevel, const std::string &event) { events.push_back(event); };
    auto tracked_bridge = std::make_shared<AnalyzerBridgeState>();
    AnalysisContext::get()->set_single_pass_resolver_bridge_state(tracked_bridge);
    auto parent_plan = std::make_shared<OneRowRelation>();
    AnalysisContext::with_outer_plan(parent_plan, [&] {
        auto parent = AnalysisContext::get();
        auto old_cache = parent->values().relation_cache;
        ResolverRunner runner(resolver, {
            [&](const Plan &processed) {
                checks.push_back(1); observed = processed;
                check(clean_project(processed), "extended check receives post-CleanupAliases tree");
                check(!events.empty(), "actual RuleExecutor post-processing precedes extended checks");
                auto context = AnalysisContext::get();
                check(context != parent && !context->values().outer_plan && context->values().relation_cache != old_cache,
                      "runner isolates ordinary analysis context and relation cache");
                check(context->get_single_pass_resolver_bridge_state() == tracked_bridge,
                      "source reset preserves tracked bridge rather than replacing it with explicit argument");
            },
            [&](const Plan &processed) { checks.push_back(2); check(processed == observed, "checks see same processed tree in order"); }
        }, settings);
        auto result = runner.resolve(input, bridge);
        check(result == observed && checks == std::vector<int>{1, 2} && clean_project(result) && !result->analyzed(),
              "runner returns checked post-processed plan without marking analyzed");
        check(AnalysisContext::get() == parent && parent->values().outer_plan == parent_plan,
              "normal completion restores original context identity");
    });
}
class ReturnInputExtension final : public ResolverExtension {
public:
    std::optional<Plan> resolve_operator(const Plan &input, LogicalPlanResolver &) const override { return input; }
    std::string name() const override { return "runner-test-extension"; }
};
void validation_precedes_postprocessing() {
    auto input = std::make_shared<Repartition>(2, true, nested_project(std::make_shared<OneRowRelation>()));
    auto extension = std::make_shared<ReturnInputExtension>();
    auto make_resolver = [&] { return std::make_shared<Resolver>(catalog(), Resolver::Extensions{extension}); };
    auto parent = AnalysisContext::get();
    size_t post_logs = 0, checks = 0;
    ResolverRunnerSettings enabled;
    enabled.rule_executor.plan_change_log.sink = [&](PlanChangeLogLevel, const std::string &) { ++post_logs; };
    ResolverRunner validating(make_resolver(), {[&](const Plan &) { ++checks; }}, enabled);
    try { validating.resolve(input); throw std::runtime_error("validator accepted an unsupported extension operator"); }
    catch (const ExtendedAnalysisException &error) { check(error.condition == "INTERNAL_ERROR" && error.sql_state == "XX000" && error.plan() == input, "source validator wrapper retains structured error and rejected plan"); }
    check(post_logs == 0 && checks == 0 && AnalysisContext::get() == parent,
          "validation failure prevents cleanup/checks and restores caller context");
    ResolverRunnerSettings disabled = enabled; disabled.validation_enabled = false;
    ResolverRunner unvalidated(make_resolver(), {[&](const Plan &processed) {
        ++checks;
        auto repartition = std::dynamic_pointer_cast<const Repartition>(processed);
        check(repartition && clean_project(repartition->child()), "validation off still performs mandatory cleanup before checks");
    }}, disabled);
    auto result = unvalidated.resolve(input);
    check(result->resolved() && checks == 1 && post_logs > 0 && AnalysisContext::get() == parent,
          "optional validator setting does not disable post-processing or extended checks");
}
void failure_boundaries() {
    auto parent = AnalysisContext::get();
    auto plan = nested_project(std::make_shared<OneRowRelation>());
    std::vector<int> calls;
    ResolverRunner extended(std::make_shared<Resolver>(catalog()), {
        [&](const Plan &processed) { check(clean_project(processed), "cleanup precedes failing extension"); calls.push_back(1); },
        [&](const Plan &) { calls.push_back(2); throw std::domain_error("extended analysis failed"); },
        [&](const Plan &) { calls.push_back(3); }
    });
    try { extended.resolve(plan); throw std::runtime_error("extended failure was hidden"); }
    catch (const std::domain_error &) {}
    check(calls == std::vector<int>{1, 2} && AnalysisContext::get() == parent,
          "check failure stops later checks and restores analysis context");
    size_t finished = 0;
    ResolverRunner metadata_failure(std::make_shared<Resolver>(catalog()), {[&](const Plan &) { ++finished; }});
    try { metadata_failure.resolve(nested_project(std::make_shared<UnresolvedRelation>(std::vector<std::string>{"unavailable"})));
          throw std::runtime_error("native metadata failure was hidden"); }
    catch (const UnsupportedAnalysisPath &) {}
    check(finished == 0 && AnalysisContext::get() == parent,
          "metadata failure does not reach validation/post-processing/check success");
}
}
int main() {
    try { AnalysisContext::with_new_analysis_context([] { context_cleanup_and_checks(); validation_precedes_postprocessing(); failure_boundaries(); });
          std::cout << "ResolverRunner contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
