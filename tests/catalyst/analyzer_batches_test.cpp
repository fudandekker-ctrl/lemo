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
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/update_outer_references.hpp"
#include "cspark/catalyst/analysis/pull_out_nondeterministic.hpp"
#include "cspark/catalyst/analysis/cleanup_aliases.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "planner_conf_fixture.hpp"
#include <iostream>
#include <type_traits>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Session final : public SessionCatalog {
public:
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) override {}
    void set_current_database_with_name_check(const std::string &s, const std::function<void(const std::string &)> &f) override { f(s); }
};
class Plugin final : public CatalogPlugin {
public:
    void initialize(std::string, CaseInsensitiveStringMap) override {}
    std::string name() const override { return "spark_catalog"; }
};
class Handler final : public HintErrorHandler {
public:
    void hint_not_recognized(const std::string &, const std::vector<Expression::Ptr> &) override { throw std::logic_error("unexpected hint execution"); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) override { throw std::logic_error("unexpected hint execution"); }
    void join_not_found_for_join_hint(const HintInfo &) override { throw std::logic_error("unexpected hint execution"); }
    void join_hint_not_supported(const HintInfo &, const std::string &) override { throw std::logic_error("unexpected hint execution"); }
    void hint_overridden(const HintInfo &) override { throw std::logic_error("unexpected hint execution"); }
};
class Probe final : public Rule<LogicalPlan> {
public:
    Probe() : Rule("BatchAssemblyProbe") {}
    mutable int calls = 0;
    Ptr apply(const Ptr &plan) const override { ++calls; return plan; }
};
// Metadata only. There is no C++ RNG, UDF evaluator or partition state.
class RandomFixture final : public NondeterministicExpression<LeafExpression> {
public:
    explicit RandomFixture(int64_t seed) : seed_(seed) {}
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::DOUBLE; }
    std::string node_name() const override { return "MetadataRandomFixture"; }
    std::string arg_string(size_t) const override { return std::to_string(seed_); }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return seed_ == static_cast<const RandomFixture &>(e).seed_; }
    size_t parameter_hash() const override { return std::hash<int64_t>{}(seed_); }
    Ptr copy_with_children(Children) const override { return std::make_shared<RandomFixture>(seed_); }
private:
    int64_t seed_;
};
// A scoped post-resolution fixture, not a default Analyzer implementation.
class BatchHost final : public Analyzer {
public:
    BatchHost(std::shared_ptr<CatalogManager> manager, AnalyzerSettings settings, std::shared_ptr<Probe> probe)
        : Analyzer(std::move(manager), std::move(settings)), probe_(std::move(probe)) {}
    Batch nondeterministic() const { return nondeterministic_batch(); }
    Batch cleanup() const { return cleanup_batch(); }
    Batch subqueries() const { return subquery_batch(); }
    std::vector<Batch> source_default_batches() const { return Analyzer::batches(); }
    std::vector<std::shared_ptr<const Rule<LogicalPlan>>> hint_resolution_rules() const override { return {probe_}; }
    void check_analysis0(const Ptr &) const override { throw UnsupportedAnalysisPath("fixture has no full CheckAnalysis"); }
protected:
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("fixture has no views"); }
    std::vector<Batch> batches() const override { return {nondeterministic_batch(),cleanup_batch()}; }
private:
    std::shared_ptr<Probe> probe_;
};
}
int main() {
    try {
        using namespace cspark::catalyst;
        static_assert(std::is_abstract_v<Analyzer>, "default Analyzer still requires complete analysis checks");
        auto conf = cspark::test::initialize_planner_conf();
        auto manager = std::make_shared<CatalogManager>(std::make_shared<Plugin>(), std::make_shared<Session>());
        conf->set_conf_string("spark.sql.analyzer.maxIterations", "5");
        AnalyzerSettings settings; settings.rule_executor.testing = true;
        settings.hint_error_handler = std::make_shared<Handler>();
        auto probe = std::make_shared<Probe>();
        BatchHost host(manager, settings, probe);
        const auto nondeterministic = host.nondeterministic(), cleanup = host.cleanup();
        check(nondeterministic.name == "Nondeterministic" && nondeterministic.strategy.kind == BatchHost::Strategy::Kind::Once &&
              nondeterministic.rules.size()==1 && dynamic_cast<const PullOutNondeterministic *>(nondeterministic.rules[0].get()),
              "source Nondeterministic is Once with the actual rule");
        check(cleanup.name == "Cleanup" && cleanup.strategy.kind == BatchHost::Strategy::Kind::FixedPoint &&
              cleanup.strategy.max_iterations==5 && cleanup.strategy.error_on_exceed &&
              cleanup.strategy.max_iterations_setting==std::optional<std::string>("spark.sql.analyzer.maxIterations") &&
              cleanup.rules.size()==1 && dynamic_cast<const CleanupAliases *>(cleanup.rules[0].get()),
              "source Cleanup retains fixed point configuration and only CleanupAliases");
        const auto subqueries = host.subqueries();
        check(subqueries.name == "Subquery" && subqueries.strategy.kind == BatchHost::Strategy::Kind::Once &&
            subqueries.rules.size() == 1 && dynamic_cast<const UpdateOuterReferences *>(subqueries.rules[0].get()),
            "source Subquery is Once with the actual UpdateOuterReferences rule");
        bool rejected = false;
        try { host.source_default_batches(); }
        catch (const UnsupportedAnalysisPath &e) { rejected = e.feature().find("Analyzer Resolution batch") == 0; }
        check(rejected && probe->calls==0, "incomplete default chain rejects assembly before executing any early or extension rule");
        auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER);
        auto data = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
        auto random = std::make_shared<RandomFixture>(33);
        auto inner = std::make_shared<Alias>(random, "inner");
        auto output = std::make_shared<Alias>(inner, "output");
        auto input = std::make_shared<Aggregate>(LogicalPlan::Expressions{random}, Aggregate::AggregateList{output}, data);
        check(input->resolved(), "post-resolution fixture requires resolved input");
        QueryPlanningTracker tracker;
        const auto result = std::dynamic_pointer_cast<const Aggregate>(host.execute_and_track(input,tracker));
        const auto projection = result ? std::dynamic_pointer_cast<const Project>(result->child()) : nullptr;
        check(projection && projection->output().size()==2 && result->grouping_expressions()[0]->deterministic(),
              "actual nondeterministic batch extracts grouping into a child projection");
        const auto cleaned = std::dynamic_pointer_cast<const Alias>(result->aggregate_expressions()[0]);
        check(cleaned && cleaned->expr_id()==output->expr_id() && dynamic_cast<const AttributeReference *>(cleaned->child().get()),
              "actual cleanup batch removes nested aliases and retains public output identity");
        check(!result->analyzed() && host.execute(result)->fast_equals(*result), "post-resolution batches are stable and do not accept analysis");
        auto alias_input = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::make_shared<Alias>(a,"nested"),"top")},data);
        bool exhausted = false;
        auto limited_conf = std::make_shared<cspark::sql::internal::SQLConf>();
        limited_conf->set_conf_string("spark.sql.analyzer.maxIterations", "2");
        cspark::sql::internal::SQLConf::with_existing_conf(limited_conf, [&] {
            try { host.execute(alias_input); }
            catch (const std::runtime_error &e) { exhausted = std::string(e.what()).find("spark.sql.analyzer.maxIterations") != std::string::npos; }
        });
        check(exhausted && !alias_input->analyzed(), "Cleanup does not weaken source maximum-iteration failure");
        const auto recovered = std::dynamic_pointer_cast<const Project>(host.execute(alias_input));
        const auto recovered_alias = recovered ? std::dynamic_pointer_cast<const Alias>(recovered->project_list()[0]) : nullptr;
        check(recovered_alias && dynamic_cast<const AttributeReference *>(recovered_alias->child().get()) &&
              host.cleanup().strategy.max_iterations == 5 && !recovered->analyzed(),
              "same Analyzer executes cleanup with restored live SQLConf after limited-scope failure");
        std::cout << "Analyzer default assembly and post-resolution batch contracts passed\n";
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
