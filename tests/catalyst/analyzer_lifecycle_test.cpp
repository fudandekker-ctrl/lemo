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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "planner_conf_fixture.hpp"
#include <iostream>
#include <type_traits>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
AnalysisException user_error(std::string condition = "USER_ERROR", std::string message = "user error") {
    Origin origin; origin.line = 9;
    return {std::move(condition), "42601", {{"detail", "kept"}}, origin, std::move(message)};
}
template<class Error, class F> void rejects(F action, const char *text) {
    try { action(); } catch (const Error &error) {
        check(std::string(error.what()).find(text) != std::string::npos, "expected error identity/message"); return;
    }
    throw std::runtime_error("missing failure");
}
class DerivedError : public AnalysisException {
public:
    DerivedError() : AnalysisException(user_error("DERIVED")) {}
    const int token = 17;
};
void priorities() {
    PreemptedError errors;
    check(!errors.get_error_opt(), "initial deferred error absent");
    errors.set(CatalystInternalError("internal", {}));
    errors.set(user_error());
    errors.set(user_error("LATER", "later"));
    try { std::rethrow_exception(errors.get_error_opt()); }
    catch (const AnalysisException &error) { check(error.condition == "USER_ERROR", "higher default priority wins; ties retain first"); }
    errors.set(DerivedError{}, 3);
    try { std::rethrow_exception(errors.get_error_opt()); }
    catch (const DerivedError &error) { check(error.token == 17, "deferred exception retains dynamic type"); }
    errors.clear(); check(!errors.get_error_opt(), "clear removes deferred error");
    errors.set(user_error("FIRST"), -2);
    errors.set(user_error("SECOND"), -1);
    try { std::rethrow_exception(errors.get_error_opt()); }
    catch (const AnalysisException &error) { check(error.condition == "SECOND", "explicit priorities including negatives"); }
}
class Checker final : public CheckAnalysis {
public:
    std::function<void(const Plan &)> body;
    mutable int calls = 0;
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("fixture has no view lookup"); }
    void check_analysis0(const Plan &plan) const override {
        ++calls;
        check(!preempted_error.get_error_opt(), "stale deferred error cleared before check body");
        if (body) body(plan);
    }
};
// Exercises a virtual schema failure during real InlineCTE preparation.
// No SQL source lookup or default checker is supplied by this fixture.
class OutputFailureFixture final : public LeafNode {
public:
    explicit OutputFailureFixture(bool analysis) : analysis_(analysis) {}
    Attributes output() const override {
        if (analysis_) throw user_error("PREPARATION_ERROR", "preparation failure");
        throw std::runtime_error("ordinary preparation failure");
    }
    std::string node_name() const override { return "OutputFailureFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return std::make_shared<OutputFailureFixture>(analysis_); }
    Ptr copy_with_children(Children) const override { return std::make_shared<OutputFailureFixture>(analysis_); }
    bool same_parameters(const LogicalPlan &other) const override { return analysis_ == static_cast<const OutputFailureFixture &>(other).analysis_; }
    size_t parameter_hash() const override { return analysis_; }
private:
    const bool analysis_;
};
void preparation_failures() {
    for (const bool analysis : {true, false}) {
        auto source = std::make_shared<OutputFailureFixture>(analysis);
        auto definition = std::make_shared<CTERelationDef>(source);
        auto reference = std::make_shared<CTERelationRef>(definition->id(),true,LogicalPlan::Attributes{},false);
        auto original = std::make_shared<WithCTE>(reference,WithCTE::Definitions{definition});
        Checker checker;
        checker.preempted_error.set(user_error("STALE"));
        try { checker.check_analysis(original); throw std::logic_error("missing preparation failure"); }
        catch (const ExtendedAnalysisException &error) {
            check(analysis && error.condition == "PREPARATION_ERROR" && error.plan() == original,
                  "preparation AnalysisException carries original plan");
        } catch (const std::runtime_error &error) {
            check(!analysis && std::string(error.what()) == "ordinary preparation failure",
                  "non-analysis preparation failure retains original type/message");
        }
        check(checker.calls == 0 && !original->analyzed() && !definition->analyzed() && !reference->analyzed(),
              "preparation failure skips check body and original analyzed mark");
        check(static_cast<bool>(checker.preempted_error.get_error_opt()), "preparation failure precedes source deferred-error cleanup");
    }
}
Plan filter_plan() { return std::make_shared<Filter>(Literal::true_literal(), std::make_shared<OneRowRelation>()); }
void lifecycle() {
    static_assert(std::is_abstract_v<CheckAnalysis> && std::is_abstract_v<Analyzer>, "partial default analyzers must not be constructible");
    static_assert(!std::is_copy_constructible_v<Checker>, "checker error state belongs to one instance");
    Checker checker;
    auto good = filter_plan();
    checker.preempted_error.set(user_error("STALE"));
    checker.check_analysis(good);
    check(checker.calls == 1 && good->analyzed() && good->children()[0]->analyzed(), "only successful check recursively marks original plan");
    check(!checker.preempted_error.get_error_opt(), "successful check clears error heap");
    auto failed = filter_plan();
    checker.body = [&](const Plan &) {
        checker.preempted_error.set(user_error("DEFERRED"));
        throw user_error("IMMEDIATE", "immediate");
    };
    try { checker.check_analysis(failed); throw std::logic_error("missing failure"); }
    catch (const ExtendedAnalysisException &error) {
        check(error.condition == "IMMEDIATE" && error.sql_state == "42601" && error.parameters.at("detail") == "kept" && error.origin.line == 9,
              "immediate error outranks deferred and retains structured identity");
        check(error.plan() == failed && error.get_simple_message() == "immediate" && error.get_message().find("Filter") != std::string::npos,
              "checked plan attachment and simple/annotated diagnostic separation");
        ExtendedAnalysisException again(error, failed);
        check(again.get_simple_message() == "immediate", "re-annotation does not embed previous plan into simple message");
    }
    check(!failed->analyzed() && !failed->children()[0]->analyzed() && !checker.preempted_error.get_error_opt(), "immediate failure clears heap and leaves entire plan unchecked");
    checker.body = [&](const Plan &) { checker.preempted_error.set(user_error("DEFERRED", "deferred")); };
    rejects<ExtendedAnalysisException>([&] { checker.check_analysis(failed); }, "deferred");
    check(!failed->analyzed() && !checker.preempted_error.get_error_opt(), "deferred failure prevents analyzed and is cleared");
    checker.body = [&](const Plan &) { checker.preempted_error.set(CatalystInternalError("internal", {})); };
    rejects<CatalystInternalError>([&] { checker.check_analysis(failed); }, "internal");
    checker.body = [&](const Plan &) { throw std::runtime_error("ordinary failure"); };
    rejects<std::runtime_error>([&] { checker.check_analysis(failed); }, "ordinary failure");
    check(!failed->analyzed() && !checker.preempted_error.get_error_opt(), "non-analysis exceptions propagate without accepting plan");
    auto definition = std::make_shared<CTERelationDef>(std::make_shared<OneRowRelation>(), 12);
    auto cte = std::make_shared<WithCTE>(std::make_shared<OneRowRelation>(), WithCTE::Definitions{definition});
    const auto before = checker.calls;
    checker.body = [&](const Plan &checked) {
        const auto *with = dynamic_cast<const WithCTE *>(checked.get());
        check(with && with->cte_defs().at(0) == definition, "dangling definition reaches check body unchanged");
        throw user_error("DANGLING_FAILURE", "dangling check failure");
    };
    rejects<ExtendedAnalysisException>([&] { checker.check_analysis(cte); }, "dangling check failure");
    check(checker.calls == before + 1 && !cte->analyzed() && !definition->analyzed(), "failed dangling check prevents analyzed mark");
    auto used_ref = std::make_shared<CTERelationRef>(definition->id(), true, definition->output(), false);
    auto used = std::make_shared<WithCTE>(used_ref, WithCTE::Definitions{definition});
    checker.body = [&](const Plan &checked) {
        check(checked == definition->child() && !used->analyzed(), "check body sees inlined plan before original acceptance");
    };
    checker.check_analysis(used);
    check(used->analyzed() && used_ref->analyzed() && definition->analyzed(), "success marks original CTE tree, not only inlined result");
    checker.body = {};
    checker.check_analysis(failed);
    check(failed->analyzed() && !checker.preempted_error.get_error_opt(), "checker can be reused after all failure kinds");
}
class Observe final : public Rule<LogicalPlan> {
public:
    Observe(QueryPlanningTracker &tracker, bool changing) : Rule("AnalyzerLifecycleProbe"), tracker_(tracker), changing_(changing) {}
    mutable int calls = 0;
    Ptr apply(const Ptr &plan) const override {
        ++calls;
        check(QueryPlanningTracker::get() == &tracker_ && AnalysisContext::get()->values().catalog_and_namespace.empty(),
              "Analyzer executes through tracker inside fresh analysis context");
        return changing_ ? std::make_shared<SubqueryAlias>("step" + std::to_string(calls), plan) : plan;
    }
private:
    QueryPlanningTracker &tracker_;
    bool changing_;
};
// Explicit lifecycle fixture, not a default Analyzer or a Hybrid implementation.
class AnalyzerFixture final : public Analyzer {
public:
    AnalyzerFixture(std::shared_ptr<Observe> rule, AnalyzerSettings settings) : Analyzer({}, std::move(settings)), rule_(std::move(rule)) {}
    void check_analysis0(const Ptr &) const override {}
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("fixture has no view lookup"); }
    Ptr execute_and_check(const Ptr &, QueryPlanningTracker &) const override { throw UnsupportedAnalysisPath("fixture has no HybridAnalyzer"); }
protected:
    std::vector<Batch> batches() const override { return {{"ResolutionProbe", analyzer_fixed_point(), {rule_}}}; }
private:
    const std::shared_ptr<Observe> rule_;
};
// Explicit observation host, matching the existing SQLConf scope fixtures.
class ConfigurationRuntime final : public cspark::sql::internal::SQLConfRuntime {
public:
    bool is_scheduler_event_loop_thread() const override { return false; }
    bool is_testing() const override { return true; }
};
void inherited_configuration_scope() {
    namespace sql = cspark::sql::internal;
    static_assert(std::is_convertible_v<Analyzer *, SQLConfHelper *>,
                  "Analyzer publicly exposes its source SQLConfHelper contract");
    static_assert(std::is_same_v<decltype(std::declval<const Analyzer &>().conf()), sql::SQLConf::Ptr>);
    sql::SQLConf::set_runtime(std::make_shared<ConfigurationRuntime>());
    QueryPlanningTracker tracker;
    AnalyzerFixture analyzer(std::make_shared<Observe>(tracker, false), {});
    const auto fallback = analyzer.conf();
    auto outer = std::make_shared<sql::SQLConf>();
    auto inner = std::make_shared<sql::SQLConf>();
    const std::string key = "spark.sql.analyzer.maxIterations";
    outer->set_conf_string(key, "17");
    inner->set_conf_string(key, "29");
    sql::SQLConf::with_existing_conf(outer, [&] {
        check(analyzer.conf() == outer && analyzer.conf()->analyzer_max_iterations() == 17,
              "preconstructed Analyzer reads the current outer SQLConf");
        sql::SQLConf::with_existing_conf(inner, [&] {
            check(analyzer.conf() == inner && analyzer.conf()->analyzer_max_iterations() == 29,
                  "same Analyzer reads nested SQLConf rather than construction configuration");
            analyzer.conf()->set_conf_string(key, "31");
            check(inner->analyzer_max_iterations() == 31 && analyzer.conf()->analyzer_max_iterations() == 31,
                  "inherited conf exposes live updates to the active SQLConf");
        });
        check(analyzer.conf() == outer && analyzer.conf()->analyzer_max_iterations() == 17,
              "nested SQLConf exit restores outer identity and value");
        try {
            sql::SQLConf::with_existing_conf(inner, [&] {
                check(analyzer.conf()->analyzer_max_iterations() == 31, "nested scope retains its live update");
                throw std::runtime_error("configuration scope probe");
            });
        } catch (const std::runtime_error &error) {
            check(std::string(error.what()) == "configuration scope probe", "scope failure retains its identity");
        }
        check(analyzer.conf() == outer, "exceptional nested exit restores outer SQLConf");
    });
    check(analyzer.conf() == fallback, "outer scope exit restores the prior SQLConf");
    // The process host remains installed; SQLConf rejects a null runtime.
}
void analyzer_entry() {
    QueryPlanningTracker tracker;
    auto rule = std::make_shared<Observe>(tracker, false);
    AnalyzerFixture analyzer(rule, {});
    rejects<UnsupportedAnalysisPath>([&] { analyzer.catalog_manager(); }, "CatalogManager");
    const RuleExecutor<LogicalPlan> &base = analyzer;
    auto input = std::make_shared<OneRowRelation>();
    AnalysisContext::ViewMetadata view; view.catalog_and_namespace = {"outer"};
    AnalysisContext::with_analysis_context(view, 4, [&] {
        const auto previous = AnalysisContext::get();
        check(base.execute_and_track(input, tracker) == input && rule->calls == 1, "Analyzer entry uses source context and converges");
        check(!input->analyzed() && AnalysisContext::get() == previous && QueryPlanningTracker::get() == nullptr,
              "execute leaves checking/status authority outside RuleExecutor");
        rejects<UnsupportedAnalysisPath>([&] { analyzer.execute_and_check(input, tracker); }, "HybridAnalyzer");
        auto attribute = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER);
        auto invalid = std::make_shared<LocalRelation>(LogicalPlan::Attributes{attribute, attribute->with_data_type(duckdb::LogicalType::VARCHAR)});
        AnalyzerSettings checked_settings; checked_settings.rule_executor.full_validation = true;
        AnalyzerFixture checked(rule, checked_settings);
        rejects<PlanValidationError>([&] { checked.execute_and_track(invalid, tracker); }, "different data types");
        check(!invalid->analyzed() && AnalysisContext::get() == previous && QueryPlanningTracker::get() == nullptr,
              "source ExprId integrity hook runs before rules and restores state on failure");
        auto changing = std::make_shared<Observe>(tracker, true);
        AnalyzerFixture limited(changing, {});
        const auto previous_conf = limited.conf();
        auto conf = std::make_shared<cspark::sql::internal::SQLConf>();
        cspark::sql::internal::SQLConf::with_existing_conf(conf, [&] {
            conf->set_conf_string("spark.sql.analyzer.maxIterations", "2");
            rejects<std::runtime_error>([&] { limited.execute_and_track(input, tracker); }, "spark.sql.analyzer.maxIterations");
            check(changing->calls == 2, "actual Analyzer execution obeys the active two-iteration limit");
            conf->set_conf_string("spark.sql.analyzer.maxIterations", "4");
            rejects<std::runtime_error>([&] { limited.execute_and_track(input, tracker); }, "spark.sql.analyzer.maxIterations");
            check(changing->calls == 6, "same Analyzer reads the updated four-iteration limit on its next execution");
        });
        check(limited.conf() == previous_conf && AnalysisContext::get() == previous &&
              !input->analyzed() && QueryPlanningTracker::get() == nullptr,
              "nonconvergence restores SQLConf, query context and tracker without accepting plan");
    });
}
}
int main() {
    try { cspark::test::initialize_planner_conf(); inherited_configuration_scope(); priorities(); lifecycle(); preparation_failures(); analyzer_entry(); std::cout << "Analyzer lifecycle passed\n"; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
