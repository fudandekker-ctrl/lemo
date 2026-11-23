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
#include "cspark/native_planning/catalyst_analyzer_settings.hpp"
#include "cspark/catalyst/analysis/function_registry.hpp"
#include "cspark/native_planning/catalyst_query.hpp"
#include "cspark/catalyst/analysis/analyzer_resolution_services.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "../native_query_fixture.hpp"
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
class AnalyzerHost final : public c::Analyzer {
public:
    using Analyzer::Analyzer;
protected:
    bool is_view(const std::vector<std::string> &) const override {
        throw c::UnsupportedAnalysisPath("test has no view lookup");
    }
};
c::AttributeSeq::Resolver names() {
    return [](const std::string &left, const std::string &right) { return d::Identifier(left) == d::Identifier(right); };
}
void factory_contract(d::DuckDB &database) {
    auto conf = test::initialize_planner_conf();
    auto manager = std::make_shared<c::CatalogManager>(std::make_shared<Plugin>(), std::make_shared<Session>());
    auto hints = std::make_shared<Handler>();
    auto owner = std::make_shared<d::Connection>(database);
    auto make = [&] { return make_native_read_analyzer_settings(owner, manager, hints, conf, names()); };
    rejects<std::invalid_argument>([&] { make_native_read_analyzer_settings({}, manager, hints, conf, names()); });
    rejects<std::invalid_argument>([&] { make_native_read_analyzer_settings(owner, {}, hints, conf, names()); });
    rejects<std::invalid_argument>([&] { make_native_read_analyzer_settings(owner, manager, {}, conf, names()); });
    rejects<std::invalid_argument>([&] { make_native_read_analyzer_settings(owner, manager, hints, {}, names()); });
    rejects<std::invalid_argument>([&] { make_native_read_analyzer_settings(owner, manager, hints, conf, {}); });
    rejects<std::invalid_argument>([&] { make_native_read_analyzer_settings(owner, manager, hints, conf,
        [](const std::string &a, const std::string &b) { return a == b; }); });
    for (bool ansi : {false, true}) {
        conf->set_conf_string("spark.sql.ansi.enabled", ansi ? "true" : "false");
        auto settings = make();
        check(settings.resolution_services->relations && settings.resolution_services->functions &&
            settings.check_analysis.grouping_type_check && settings.check_analysis.constant_evaluator,
            "factory supplies shared catalog services and real CheckAnalysis dependencies");
        auto plan = read_query(*owner);
        AnalyzerHost analyzer(manager, settings);
        c::QueryPlanningTracker tracker;
        const auto analyzed = analyzer.execute_and_check(plan, tracker);
        check(analyzed->analyzed() && analyzer.execute_and_check(analyzed, tracker) == analyzed,
            "factory settings are consumed by original Analyzer and CheckAnalysis without stage overrides");
        auto wrong = std::make_shared<sql::internal::SQLConf>();
        sql::internal::SQLConf::with_existing_conf(wrong, [&] {
            rejects<c::UnsupportedAnalysisPath>([&] { analyzer.execute_and_check(analyzed, tracker); });
            rejects<c::UnsupportedAnalysisPath>([&] { analyzer.execute(plan); });
        });
        for (const auto &change : std::vector<std::pair<std::string, std::string>>{
                {"spark.sql.caseSensitive", "true"},
                {"spark.sql.ansi.enabled", ansi ? "false" : "true"}}) {
            const auto before = conf->get_conf_string(change.first);
            conf->set_conf_string(change.first, change.second);
            rejects<c::UnsupportedAnalysisPath>([&] { settings.resolution_services->validate_read_plan(plan); });
            if (before) conf->set_conf_string(change.first, *before); else conf->unset_conf(change.first);
            settings.resolution_services->validate_read_plan(plan);
        }
        const auto project = std::dynamic_pointer_cast<const c::Project>(plan);
        auto escaped = std::make_shared<c::Project>(c::Project::ProjectList{
            std::make_shared<c::AttributeReference>("key", d::LogicalType::BIGINT, false)}, project->child());
        rejects<std::invalid_argument>([&] { settings.resolution_services->validate_read_plan(escaped); });
    }
    // Retaining just one typed borrowed-helper wrapper must suffice; do not
    // rely on the validator or a hidden owner side-slot to anchor its lifetime.
    std::weak_ptr<d::Connection> weak;
    c::CastSupport::CastFactory cast;
    {
        auto isolated = std::make_shared<d::Connection>(database);
        weak = isolated;
        auto settings = make_native_read_analyzer_settings(isolated, manager, hints, conf, names());
        cast = settings.resolution_services->cast;
    }
    check(!weak.expired(), "standalone cast helper retains actual native connection");
    auto literal = std::make_shared<c::Literal>(d::Value::BIGINT(7));
    auto bound = cast(literal, d::LogicalType::DOUBLE);
    check(bound->native_binding().has_value(), "retained cast helper still performs actual native binding");
    cast = {};
    check(weak.expired(), "no hidden cycle retains query connection after final helper release");
    const auto retained_helper = [&](const auto &extract) {
        std::function<void()> action;
        {
            auto isolated = std::make_shared<d::Connection>(database);
            weak = isolated;
            auto plan = read_query(*isolated);
            auto settings = make_native_read_analyzer_settings(isolated, manager, hints, conf, names());
            action = extract(settings, plan);
        }
        check(!weak.expired(), "a standalone typed helper owns its borrowed connection");
        action();
        action = {};
        check(weak.expired(), "standalone helper releases connection without an owner side-slot");
    };
    retained_helper([&](const c::AnalyzerSettings &settings, const LP &) -> std::function<void()> {
        return [evaluate = settings.check_analysis.constant_evaluator, literal] {
            const auto result = evaluate(literal);
            check(result.value() && result.value()->GetValue<int64_t>() == 7,
                "retained constant provider evaluates with native engine");
        };
    });
    retained_helper([](const c::AnalyzerSettings &settings, const LP &) -> std::function<void()> {
        return [grouping = settings.check_analysis.grouping_type_check] { grouping(d::LogicalType::BIGINT); };
    });
    retained_helper([&](const c::AnalyzerSettings &settings, const LP &) -> std::function<void()> {
        return [helper = settings.resolution_services->implicit_casts, literal] {
            check(helper->apply(literal) == literal, "retained ImplicitTypeCoercion preserves literal");
        };
    });
    retained_helper([&](const c::AnalyzerSettings &settings, const LP &) -> std::function<void()> {
        return [helper = settings.resolution_services->string_promotion, literal] {
            check(helper->apply(literal) == literal, "retained ordinary promotion preserves literal");
        };
    });
    retained_helper([&](const c::AnalyzerSettings &settings, const LP &) -> std::function<void()> {
        return [helper = settings.resolution_services->ansi_string_promotion, literal] {
            check(helper->apply(literal) == literal, "retained ANSI promotion preserves literal");
        };
    });
    retained_helper([](const c::AnalyzerSettings &settings, const LP &plan) -> std::function<void()> {
        return [helper = settings.resolution_services->collation_type_casts, plan] { helper->apply(plan); };
    });
    retained_helper([](const c::AnalyzerSettings &settings, const LP &plan) -> std::function<void()> {
        return [validate = settings.resolution_services->validate_read_plan, plan] { validate(plan); };
    });
}
} // namespace
int main() {
    try {
        d::DuckDB database(nullptr);
        factory_contract(database);
        std::cout << "Native read Analyzer settings factory contracts passed\n";
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n'; return 1;
    }
}
