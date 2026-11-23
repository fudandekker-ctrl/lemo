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
#include "cspark/native_planning/catalyst_analyzer_read.hpp"
#include "cspark/native_planning/catalyst_query.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_collation.hpp"
#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/analyzer_resolution_services.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/function_resolution.hpp"
#include "cspark/catalyst/analysis/relation_resolution.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "../native_query_fixture.hpp"
#include <algorithm>
#include <iostream>
namespace {
using namespace cspark;
namespace c = cspark::catalyst;
namespace d = duckdb;
using LP = c::LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error("required native read analysis error was not preserved");
}
LP read_query(d::Connection &connection) {
    Schema schema{{7, "key", {TypeKind::BigInt}, false}, {31, "value", {TypeKind::Varchar}, true}};
    auto query = test::scan_query_fixture("fixed_table", TableDefinition({"must_not_be_read.parquet"}, schema));
    query.native_blocks[0].filter = comparison_expression(">", test::query_column(query, 1, "key"), integer_expression(2));
    test::query_outputs(query, {{"first", test::query_column(query, 1, "value")},
        {"second", test::query_column(query, 1, "key")}, {"repeat", test::query_column(query, 1, "value")}});
    return build_catalyst_query(connection, query);
}
void native_domain(d::Connection &connection) {
    auto plan = read_query(connection);
    validate_native_analyzer_read_plan(connection, plan);
    check(!plan->analyzed(), "native capability validation never marks analyzed");
    auto project = std::dynamic_pointer_cast<const c::Project>(plan);
    auto input = project->child();
    auto foreign = std::make_shared<c::AttributeReference>("key", d::LogicalType::BIGINT, false);
    auto escaped = std::make_shared<c::Project>(c::Project::ProjectList{foreign}, input);
    rejects<std::invalid_argument>([&] { validate_native_analyzer_read_plan(connection, escaped); });
    auto unknown = std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(c::UnresolvedAttribute::quoted("key"), "unresolved")}, input);
    rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection, unknown); });
    auto filter = std::dynamic_pointer_cast<const c::Filter>(input);
    auto comparison = std::dynamic_pointer_cast<const c::BinaryComparison>(filter->condition());
    auto stale = *comparison->native_binding(); stale.can_throw = !stale.can_throw;
    auto corrupted = std::make_shared<c::Filter>(comparison->with_native_binding(stale), filter->child());
    rejects<std::invalid_argument>([&] { validate_native_analyzer_read_plan(connection, corrupted); });
    rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection, std::make_shared<c::Distinct>(plan)); });
    auto same_type_cast = CatalystExpressionCompiler(connection, c::AttributeSeq(input->output())).bind_cast(
        std::make_shared<c::Cast>(input->output()[0], input->output()[0]->data_type()));
    auto unsupported_cast = std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(same_type_cast, "cast")}, input);
    rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection, unsupported_cast); });
    auto leaf = std::make_shared<c::OneRowRelation>();
    validate_native_analyzer_read_plan(connection, leaf);
    check(!leaf->analyzed(), "OneRow leaf declarations are not compiled as empty-scope references");
    const Schema schema{{9, "k", {TypeKind::BigInt}, false}};
    TableDefinition definition({}, schema);
    TableCatalog tables{{"left", definition}, {"right", definition}};
    for (auto kind : {NativeJoinKind::Inner, NativeJoinKind::Left, NativeJoinKind::Right, NativeJoinKind::Full}) {
        auto query = test::join_query_fixture(tables, "left", "right", kind);
        auto left = std::make_shared<BoundExpression>(*test::query_column(query, 1, "k"));
        auto right = std::make_shared<BoundExpression>(*test::query_column(query, 2, "k"));
        left->nullable = kind == NativeJoinKind::Right || kind == NativeJoinKind::Full;
        right->nullable = kind == NativeJoinKind::Left || kind == NativeJoinKind::Full;
        query.native_blocks[0].joins.back().condition = comparison_expression("=", left, right);
        test::query_outputs(query, {{"left", left}, {"right", right}});
        validate_native_analyzer_read_plan(connection, build_catalyst_query(connection, query));
    }
}
// Metadata collaborators only. No view/catalog lookup is fabricated by the
// read query, and no testing Analyzer stage or checker replaces the real one.
class Session final : public c::SessionCatalog {
public:
    Session() : SessionCatalog(std::make_shared<c::SimpleFunctionRegistry>()) {}
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) override { throw std::logic_error("not used"); }
    void set_current_database_with_name_check(const std::string &, const std::function<void(const std::string &)> &) override { throw std::logic_error("not used"); }
};
class Plugin final : public c::CatalogPlugin {
public:
    void initialize(std::string, c::CaseInsensitiveStringMap) override { throw std::logic_error("not used"); }
    std::string name() const override { return "spark_catalog"; }
};
class Handler final : public c::HintErrorHandler {
public:
    void hint_not_recognized(const std::string &, const std::vector<c::Expression::Ptr> &) override { throw std::logic_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) override { throw std::logic_error("unexpected hint"); }
    void join_not_found_for_join_hint(const c::HintInfo &) override { throw std::logic_error("unexpected hint"); }
    void join_hint_not_supported(const c::HintInfo &, const std::string &) override { throw std::logic_error("unexpected hint"); }
    void hint_overridden(const c::HintInfo &) override { throw std::logic_error("unexpected hint"); }
};
class LateUnsupported final : public c::Rule<c::LogicalPlan> {
public:
    LateUnsupported() : Rule("NativeReadPostHocProbe", true) {}
    Ptr apply(const Ptr &plan) const override { return std::make_shared<c::Distinct>(plan); }
};
class AnalyzerHost final : public c::Analyzer {
public:
    using Analyzer::Analyzer;
    std::vector<Batch> source_batches() const { return c::Analyzer::batches(); }
    std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>> after;
    std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>> post_hoc_resolution_rules() const override { return after; }
protected:
    bool is_view(const std::vector<std::string> &) const override { throw c::UnsupportedAnalysisPath("test has no view lookup"); }
};
std::shared_ptr<c::AnalyzerResolutionServices> services(d::Connection &connection,
        const std::shared_ptr<c::CatalogManager> &manager, int &checks) {
    auto result = std::make_shared<c::AnalyzerResolutionServices>();
    auto names = [](const std::string &left, const std::string &right) { return d::Identifier(left) == d::Identifier(right); };
    result->columns.name_comparator = names;
    result->relations = std::make_shared<c::RelationResolution>(manager, names);
    result->functions = std::make_shared<c::FunctionResolution>(manager, result->relations);
    result->default_collation = std::make_shared<c::ApplyDefaultCollationToStringType>();
    result->collation_type_casts = std::make_shared<c::CollationTypeCasts>(make_native_collation_type_coercion(connection));
    result->collation = std::make_shared<c::CollationRulesRunner>(result->default_collation, result->collation_type_casts);
    result->cast = [&connection](c::Expression::Ptr child, d::LogicalType target) {
        return CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_cast(std::make_shared<c::Cast>(child, std::move(target)));
    };
    result->implicit_casts = std::make_shared<c::ImplicitTypeCoercion>(native_implicit_type_coercion_bindings(connection));
    result->string_promotion = std::make_shared<c::StringPromotionTypeCoercion>(native_string_promotion_type_coercion_bindings(connection));
    result->ansi_string_promotion = std::make_shared<c::AnsiStringPromotionTypeCoercion>(native_ansi_string_promotion_type_coercion_bindings(connection));
    result->validate_read_plan = [&connection, &checks](const LP &plan) { ++checks; validate_native_analyzer_read_plan(connection, plan); };
    return result;
}
void original_analyzer(d::Connection &connection) {
    auto conf = test::initialize_planner_conf();
    auto manager = std::make_shared<c::CatalogManager>(std::make_shared<Plugin>(), std::make_shared<Session>());
    for (bool ansi : {false, true}) {
        conf->set_conf_string("spark.sql.ansi.enabled", ansi ? "true" : "false");
        int checks = 0;
        auto native = services(connection, manager, checks);
        c::AnalyzerSettings settings;
        settings.resolution_services = native;
        settings.hint_error_handler = std::make_shared<Handler>();
        settings.check_analysis.name_comparator = native->columns.name_comparator;
        // These optional rule/test checks are off. The actual input/output
        // capability proof must still run unconditionally twice per execution.
        settings.rule_executor.testing = false;
        settings.rule_executor.full_validation = false;
        settings.rule_executor.lightweight_validation = false;
        AnalyzerHost analyzer(manager, settings);
        const auto batches = analyzer.source_batches();
        auto resolution = std::find_if(batches.begin(), batches.end(), [](const auto &batch) { return batch.name == "Resolution"; });
        check(resolution != batches.end() && resolution->strategy.kind == AnalyzerHost::Strategy::Kind::FixedPoint &&
            resolution->strategy.error_on_exceed && resolution->strategy.max_iterations_setting == std::optional<std::string>("spark.sql.analyzer.maxIterations"),
            "original Resolution FixedPoint contract retained");
        auto references = std::find_if(resolution->rules.begin(), resolution->rules.end(), [](const auto &rule) {
            return rule->rule_name() == "org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveReferences";
        });
        check(references != resolution->rules.end() && std::next(references) != resolution->rules.end() &&
            (*std::next(references))->rule_name() == "org.apache.spark.sql.catalyst.analysis.ResolveLateralColumnAliasReference",
            "source ResolveReferences/LCA adjacency preserved");
        check(std::none_of(batches.begin(), batches.end(), [](const auto &batch) { return batch.name == "UDF" || batch.name == "DML rewrite"; }),
            "empty inapplicable groups filtered without fake rules");
        auto plan = read_query(connection); c::QueryPlanningTracker tracker;
        check(!plan->analyzed(), "adapter does not pre-mark analyzed");
        auto analyzed = analyzer.execute_and_check(plan, tracker);
        check(analyzed->analyzed() && checks == 2, "real default Analyzer and CheckAnalysis complete after unconditional pre/post proof");
        check(analyzer.execute_and_check(analyzed, tracker) == analyzed && checks == 3, "analyzed fast path retains original object without re-executing batches but still proves native capability");
        auto invalid = std::make_shared<c::Distinct>(read_query(connection));
        rejects<c::UnsupportedAnalysisPath>([&] { analyzer.execute_and_check(invalid, tracker); });
        check(checks == 4 && !invalid->analyzed(), "pre-proof refuses outside-domain input before any successful analysis");
        AnalyzerHost corrupted(manager, settings); corrupted.after = {std::make_shared<LateUnsupported>()};
        auto original = read_query(connection);
        rejects<c::UnsupportedAnalysisPath>([&] { corrupted.execute_and_check(original, tracker); });
        check(checks == 6 && !original->analyzed(), "post-proof catches unsupported extension output before CheckAnalysis can mark success");
        // These deliberately forged markers are negative fixtures: the
        // native proof must reject them instead of using a marker as authority.
        auto marked_outside = std::make_shared<c::Distinct>(read_query(connection));
        marked_outside->set_analyzed();
        rejects<c::UnsupportedAnalysisPath>([&] { analyzer.execute_and_check(marked_outside, tracker); });
        auto fresh_project = std::dynamic_pointer_cast<const c::Project>(read_query(connection));
        auto fresh_filter = std::dynamic_pointer_cast<const c::Filter>(fresh_project->child());
        auto bound = std::dynamic_pointer_cast<const c::BinaryComparison>(fresh_filter->condition());
        auto stale_binding = *bound->native_binding(); stale_binding.can_throw = !stale_binding.can_throw;
        auto marked_stale = std::make_shared<c::Project>(fresh_project->project_list(),
            std::make_shared<c::Filter>(bound->with_native_binding(stale_binding), fresh_filter->child()));
        marked_stale->set_analyzed();
        rejects<std::invalid_argument>([&] { analyzer.execute_and_check(marked_stale, tracker); });
        check(checks == 8, "analyzed markers cannot hide outside-domain plans or stale backend bindings");
        auto direct_input = read_query(connection);
        const auto before_direct = checks;
        auto direct = analyzer.execute(direct_input);
        check(checks == before_direct + 2 && !direct->analyzed(),
            "direct execute runs unconditional pre/post proof and leaves analysis marking to CheckAnalysis");
        auto missing = std::make_shared<c::AnalyzerResolutionServices>(*native); missing->validate_read_plan = {};
        settings.resolution_services = missing;
        AnalyzerHost no_proof(manager, settings);
        rejects<c::UnsupportedAnalysisPath>([&] { no_proof.execute(read_query(connection)); });
        settings.resolution_services = {};
        AnalyzerHost old_default(manager, settings);
        rejects<c::UnsupportedAnalysisPath>([&] { old_default.source_batches(); });
    }
}
} // namespace
int main() {
    try { d::DuckDB database(nullptr); d::Connection connection(database); native_domain(connection); original_analyzer(connection);
        std::cout << "Native read Analyzer default assembly and capability contracts passed\n"; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
