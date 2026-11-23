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
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/optimizer/optimizer_services.hpp"
#include "cspark/catalyst/optimizer/check_cartesian_products.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/subquery.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_value_window.hpp"
#include "planner_conf_fixture.hpp"
#include <iostream>
#include <type_traits>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
class TraceRule final : public Rule<LogicalPlan> {
public:
    TraceRule(std::string name, int &calls, std::function<Ptr(const Ptr &)> action = {})
        : Rule(std::move(name), true), calls_(calls), action_(std::move(action)) {}
    Ptr apply(const Ptr &p) const override { ++calls_; return action_ ? action_(p) : p; }
private:
    int &calls_;
    const std::function<Ptr(const Ptr &)> action_;
};
// A source-supported custom defaultBatches fixture, never a production default.
class CustomOptimizer final : public Optimizer {
public:
    CustomOptimizer(std::vector<Batch> batches, OptimizerSettings settings = {}, std::optional<std::vector<std::string>> protected_rules = {})
        : Optimizer(nullptr, std::move(settings)), defaults_(std::move(batches)), protected_(std::move(protected_rules)) {}
    std::vector<Batch> default_batches() const override { ++default_calls; return defaults_; }
    std::vector<std::string> non_excludable_rules() const override {
        ++protected_calls; return protected_.value_or(Optimizer::non_excludable_rules());
    }
    using Optimizer::batches;
    using Optimizer::optimizer_fixed_point;
    using Optimizer::excluded_once_batches;
    using Optimizer::validate_plan_changes;
    using Optimizer::validate_plan_changes_lightweight;
    mutable int default_calls = 0, protected_calls = 0;
private:
    const std::vector<Batch> defaults_;
    const std::optional<std::vector<std::string>> protected_;
};
class UnassembledOptimizer final : public Optimizer {
public:
    explicit UnassembledOptimizer(OptimizerSettings s = {}) : Optimizer(nullptr, std::move(s)) {}
};
// Exposes nonvirtual assembly boundaries, not another optimizer implementation.
class BatchProbe final : public Optimizer {
public:
    explicit BatchProbe(OptimizerSettings s = {}) : Optimizer(nullptr, std::move(s)) {}
    using Optimizer::finish_analysis_batch;
    using Optimizer::operator_optimization_rule_set;
    using Optimizer::operator_optimization_batches;
    using Optimizer::decimal_optimizations_batch;
    using Optimizer::object_expressions_optimization_batch;
    using Optimizer::replace_operators_batch;
    using Optimizer::excluded_rules_for_assembly;
    RuleList extension_rules;
    RuleList extended_operator_optimization_rules() const override { return extension_rules; }
    using Optimizer::local_relation_early_batch;
    using Optimizer::aggregate_batch;
    using Optimizer::check_cartesian_products_batch;
    using Factory = Batch (Optimizer::*)() const;
    std::vector<Batch> available() const {
        return {rewrite_with_expression_batch(), eliminate_distinct_batch(), inline_cte_batch(),
            union_batch(), local_relation_early_batch(), pullup_correlated_expressions_batch(), subquery_batch(), aggregate_batch(),
            clean_up_temporary_cte_info_batch(), update_cte_relation_stats_batch(),
            join_reorder_batch(), eliminate_sorts_batch(), distinct_aggregate_rewrite_batch(), local_relation_batch(),
            check_cartesian_products_batch(), replace_update_fields_expression_batch(), rewrite_subquery_batch(), infer_filters_batch(), push_extra_predicate_through_join_batch(), optimize_one_row_plan_batch(), normalize_floating_numbers_batch()};
    }
    void check_missing() const {
        const std::vector<Factory> missing{&BatchProbe::replace_operators_batch,
            &BatchProbe::decimal_optimizations_batch,
            &BatchProbe::object_expressions_optimization_batch};
        for (const auto factory : missing) {
            bool rejected = false;
            try { (this->*factory)(); } catch (const UnsupportedOptimizerPath &) { rejected = true; }
            check(rejected, "missing source group must refuse assembly");
        }
    }
};
auto row() { return std::make_shared<OneRowRelation>(); }
auto literal(int n) { return std::make_shared<Literal>(duckdb::Value::INTEGER(n)); }
auto project(Expression::Ptr e) { return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(e, "value")}, row()); }
// Explicit observation host, matching the existing SQLConf scope fixtures.
class ConfigurationRuntime final : public cspark::sql::internal::SQLConfRuntime {
public:
    bool is_scheduler_event_loop_thread() const override { return false; }
    bool is_testing() const override { return true; }
};
void inherited_configuration_scope() {
    namespace sql = cspark::sql::internal;
    static_assert(std::is_convertible_v<Optimizer *, SQLConfHelper *>,
                  "Optimizer publicly exposes its source SQLConfHelper contract");
    static_assert(std::is_same_v<decltype(std::declval<const Optimizer &>().conf()), sql::SQLConf::Ptr>);
    sql::SQLConf::set_runtime(std::make_shared<ConfigurationRuntime>());
    CustomOptimizer optimizer({});
    const auto fallback = optimizer.conf();
    auto outer = std::make_shared<sql::SQLConf>();
    auto inner = std::make_shared<sql::SQLConf>();
    const std::string key = "spark.sql.optimizer.maxIterations";
    outer->set_conf_string(key, "17");
    inner->set_conf_string(key, "29");
    sql::SQLConf::with_existing_conf(outer, [&] {
        check(optimizer.conf() == outer && optimizer.conf()->optimizer_max_iterations() == 17,
              "preconstructed Optimizer reads the current outer SQLConf");
        sql::SQLConf::with_existing_conf(inner, [&] {
            check(optimizer.conf() == inner && optimizer.conf()->optimizer_max_iterations() == 29,
                  "same Optimizer reads nested SQLConf rather than construction configuration");
            optimizer.conf()->set_conf_string(key, "31");
            check(inner->optimizer_max_iterations() == 31 && optimizer.conf()->optimizer_max_iterations() == 31,
                  "inherited conf exposes live updates to the active SQLConf");
        });
        check(optimizer.conf() == outer && optimizer.conf()->optimizer_max_iterations() == 17,
              "nested SQLConf exit restores outer identity and value");
        try {
            sql::SQLConf::with_existing_conf(inner, [&] {
                check(optimizer.conf()->optimizer_max_iterations() == 31, "nested scope retains its live update");
                throw std::runtime_error("configuration scope probe");
            });
        } catch (const std::runtime_error &error) {
            check(std::string(error.what()) == "configuration scope probe", "scope failure retains its identity");
        }
        check(optimizer.conf() == outer, "exceptional nested exit restores outer SQLConf");
    });
    check(optimizer.conf() == fallback, "outer scope exit restores the prior SQLConf");
    // The process host remains installed; SQLConf rejects a null runtime.
}
void native_batch_assembly() {
    BatchProbe unconfigured;
    bool missing_services = false;
    try { unconfigured.local_relation_early_batch(); }
    catch (const UnsupportedOptimizerPath &) { missing_services = true; }
    check(missing_services, "native LocalRelation group must not fabricate evaluator");
    unconfigured.check_missing();
    duckdb::DuckDB database(nullptr);
    auto connection = std::make_shared<duckdb::Connection>(database);
    auto services = std::make_shared<OptimizerServices>();
    services->local_relations = std::make_shared<cspark::NativeLocalRelationEvaluator>(connection);
    services->cross_join_enabled = false;
    cspark::sql::internal::SQLConf::get()->set_conf_string("spark.sql.optimizer.maxIterations", "9");
    OptimizerSettings settings; settings.services = services;
    BatchProbe probe(settings);
    const auto groups = probe.available();
    const std::vector<std::string> names{"Rewrite With expression", "Eliminate Distinct", "Inline CTE",
        "Union", "LocalRelation early", "Pullup Correlated Expressions", "Subquery", "Aggregate", "Clean Up Temporary CTE Info",
        "Update CTE Relation Stats", "Join Reorder", "Eliminate Sorts", "Distinct Aggregate Rewrite", "LocalRelation",
        "Check Cartesian Products", "ReplaceUpdateFieldsExpression", "RewriteSubquery", "Infer Filters", "Push extra predicate through join", "Optimize One Row Plan", "NormalizeFloatingNumbers"};
    const std::vector<size_t> sizes{1, 1, 1, 3, 3, 3, 2, 2, 1, 1, 1, 2, 1, 3, 1, 1, 7, 2, 2, 1, 1};
    check(groups.size() == names.size() && sizes.size() == names.size(), "complete available group expectations");
    for (size_t i = 0; i < groups.size(); ++i) {
        check(groups[i].name == names[i] && groups[i].rules.size() == sizes[i], "original available batch names and group sizes");
        for (const auto &rule : groups[i].rules) check(bool(rule), "assembled groups contain actual rules");
    }
    check(groups.back().strategy.kind == Optimizer::Strategy::Kind::Once &&
        groups.back().rules[0]->rule_name() == "org.apache.spark.sql.catalyst.optimizer.NormalizeFloatingNumbers",
        "native floating normalization retains its original Once group and concrete rule");
    check(groups[10].strategy.kind == Optimizer::Strategy::Kind::FixedPoint &&
        groups[10].strategy.max_iterations == 1, "CBO batch is FixedPoint(1), not Once");
    check(groups[7].strategy.max_iterations == 9 && groups[7].strategy.max_iterations_setting ==
        "spark.sql.optimizer.maxIterations", "normal fixed points use query configuration");
    const std::string prefix = "org.apache.spark.sql.catalyst.optimizer.";
    check(groups[3].rules[0]->rule_name() == prefix + "RemoveNoopOperators" &&
        groups[3].rules[1]->rule_name() == prefix + "CombineUnions" &&
        groups[3].rules[2]->rule_name() == prefix + "RemoveNoopUnion", "Union source order");
    check(groups[4].rules[0]->rule_name() == prefix + "ConvertToLocalRelation" &&
        groups[4].rules[1]->rule_name() == prefix + "PropagateEmptyRelation" &&
        groups[4].rules[2]->rule_name() == "org.apache.spark.sql.catalyst.analysis.UpdateAttributeNullability",
        "native conversion precedes empty propagation and nullability repair");
    auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER, false);
    auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    auto agg = std::make_shared<Aggregate>(Expression::Children{a, literal(7), a}, Aggregate::AggregateList{a}, input);
    CustomOptimizer aggregate({probe.aggregate_batch()}, settings);
    auto reduced = std::dynamic_pointer_cast<const Aggregate>(aggregate.execute(agg));
    check(reduced && reduced->grouping_expressions().size() == 1 &&
        reduced->grouping_expressions()[0]->semantic_equals(*a), "real two-rule Aggregate batch removes constants and repetition");
    auto local_project = std::make_shared<Project>(Project::ProjectList{a}, input);
    CustomOptimizer local({probe.local_relation_early_batch()}, settings);
    auto converted = std::dynamic_pointer_cast<const LocalRelation>(local.execute(local_project));
    check(converted && converted->max_rows() == 0 && converted->output()[0]->expr_id() == a->expr_id(),
        "real early batch uses native evaluator while preserving empty output identity");
    bool rejected = false;
    auto join = std::make_shared<Join>(row(), row(), std::make_shared<Inner>(), std::nullopt, JoinHint{});
    try { CustomOptimizer({probe.check_cartesian_products_batch()}, settings).execute(join); }
    catch (const CartesianProductError &) { rejected = true; }
    check(rejected, "query crossJoinEnabled setting reaches actual Cartesian checker");
    bool incomplete = false;
    try { probe.execute(row()); } catch (const UnsupportedOptimizerPath &) { incomplete = true; }
    check(incomplete, "available native services cannot turn incomplete default into partial optimizer");
}
void explicit_native_assembly_exclusions() {
    const std::string prefix = "org.apache.spark.sql.catalyst.optimizer.";
    const std::string key = "spark.sql.optimizer.excludedRules";
    const auto conf = cspark::sql::internal::SQLConf::get();
    // The two existing candidates are not native-qualified; retaining their
    // independent tests does not authorize installing them into this consumer.
    const std::vector<std::string> missing{"OptimizeRand", "ReorderAssociativeOperator", "EliminateSerialization",
        "UnwrapCastInBinaryComparison", "OptimizeCsvJsonExprs", "NullPropagation", "PushFoldableIntoBranches"};
    const auto configure = [&](const std::vector<std::string> &names) {
        std::string text = " , ";
        for (const auto &name : names) text += prefix + name + ", ";
        conf->set_conf_string(key, text);
    };
    const auto refuses = [](const std::function<void()> &body, const std::string &feature) {
        try { body(); }
        catch (const UnsupportedOptimizerPath &error) {
            check(std::string(error.what()).find(feature) != std::string::npos, "refusal names the actual unavailable rule");
            return;
        }
        throw std::runtime_error("unavailable implementation accepted without explicit exclusion");
    };
    duckdb::DuckDB database(nullptr);
    auto connection = std::make_shared<duckdb::Connection>(database);
    auto native = std::make_shared<OptimizerServices>();
    native->constant_evaluator = [connection](const Expression::Ptr &e) {
        return ConstantEvaluation::evaluated(cspark::CatalystExpressionCompiler(*connection, AttributeSeq({})).evaluate_constant(e));
    };
    native->eliminate_outer_join.evaluate = native->constant_evaluator;
    native->scalar_subqueries.evaluator = native->constant_evaluator;
    native->window_functions = cspark::make_native_window_functions_backend(connection);
    OptimizerSettings settings; settings.services = native;
    BatchProbe optimizer(settings);
    refuses([&] { optimizer.operator_optimization_rule_set(); }, "OptimizeRand");
    for (const auto &required : missing) {
        auto excluded = missing;
        excluded.erase(std::remove(excluded.begin(), excluded.end(), required), excluded.end());
        configure(excluded);
        refuses([&] { optimizer.operator_optimization_rule_set(); }, required);
    }
    configure(missing);
    const auto operators = optimizer.operator_optimization_rule_set();
    const std::vector<std::string> source_order{
        "PushProjectionThroughUnion",
        "PushProjectionThroughLimit",
        "ReorderJoin",
        "EliminateOuterJoin",
        "PushDownPredicates",
        "PushDownLeftSemiAntiJoin",
        "PushLeftSemiLeftAntiThroughJoin",
        "OptimizeJoinCondition",
        "LimitPushDown",
        "LimitPushDownThroughWindow",
        "ColumnPruning",
        "GenerateOptimization",
        "CollapseRepartition",
        "CollapseProject",
        "OptimizeWindowFunctions",
        "CollapseWindow",
        "EliminateOffsets",
        "EliminateLimits",
        "CombineUnions",
        "OptimizeRepartition",
        "EliminateWindowPartitions",
        "TransposeWindow",
        "NullPropagation",
        "RewriteNonCorrelatedExists",
        "NullDownPropagation",
        "ConstantPropagation",
        "FoldablePropagation",
        "OptimizeIn",
        "OptimizeRand",
        "ConstantFolding",
        "EliminateAggregateFilter",
        "ReorderAssociativeOperator",
        "LikeSimplification",
        "BooleanSimplification",
        "SimplifyConditionals",
        "PushFoldableIntoBranches",
        "SimplifyBinaryComparison",
        "ReplaceNullWithFalseInPredicate",
        "PruneFilters",
        "SimplifyCasts",
        "SimplifyCaseConversionExpressions",
        "RewriteCorrelatedScalarSubquery",
        "RewriteLateralSubquery",
        "EliminateSerialization",
        "RemoveRedundantAliases",
        "RemoveRedundantAggregates",
        "UnwrapCastInBinaryComparison",
        "RemoveNoopOperators",
        "OptimizeUpdateFields",
        "SimplifyExtractValueOps",
        "OptimizeCsvJsonExprs",
        "CombineConcats",
        "PushdownPredicatesAndPruneColumnsForCTEDef",
    };
    std::vector<std::string> expected;
    for (const auto &name : source_order)
        if (std::find(missing.begin(), missing.end(), name) == missing.end()) expected.push_back(prefix + name);
    check(operators.size() == 46 && operators.size() == expected.size(), "only the seven explicitly excluded unavailable or unqualified source rules are absent");
    for (size_t i = 0; i < expected.size(); ++i)
        check(operators[i] && operators[i]->rule_name() == expected[i], "actual Operator order matches fixed Spark");
    const auto batches = optimizer.operator_optimization_batches();
    check(batches.size() == 4 && batches[0].name == "Operator Optimization before Inferring Filters" &&
        batches[2].name == "Operator Optimization after Inferring Filters" && batches[0].rules == batches[2].rules,
        "both fixed-point rounds share concrete rule objects in source order");
    check(batches[0].strategy.kind == Optimizer::Strategy::Kind::FixedPoint &&
        batches[1].strategy.kind == Optimizer::Strategy::Kind::Once, "Operator and Infer Filters strategies retained");
    int extension_calls = 0;
    auto extension = std::make_shared<TraceRule>("native.assembly.extension", extension_calls);
    optimizer.extension_rules.push_back(extension);
    const auto extended = optimizer.operator_optimization_batches();
    check(extended[0].rules.back() == extension && extended[2].rules == extended[0].rules,
        "source extension remains after native built-ins and is shared across both rounds");
    auto boolean = std::make_shared<And>(std::make_shared<Literal>(duckdb::Value::BOOLEAN(true)),
        std::make_shared<Literal>(duckdb::Value::BOOLEAN(false)));
    CustomOptimizer actual({extended[0], extended[2]}, settings);
    auto optimized = std::dynamic_pointer_cast<const Project>(actual.execute(project(boolean)));
    check(bool(optimized), "real Operator batches preserve the result projection");
    auto value = std::dynamic_pointer_cast<const Literal>(
        std::dynamic_pointer_cast<const Alias>(optimized->project_list().at(0))->child());
    check(value && value->value() == duckdb::Value::BOOLEAN(false) && extension_calls >= 2,
        "real native rules simplify the boolean plan and execute both extension rounds");
    auto protected_exclusions = missing;
    protected_exclusions.insert(protected_exclusions.end(), {"RewriteCorrelatedScalarSubquery", "RewriteLateralSubquery"});
    configure(protected_exclusions);
    check(optimizer.operator_optimization_rule_set().size() == operators.size(), "protected lowering cannot avoid construction");
    auto no_scalar = std::make_shared<OptimizerServices>(*native); no_scalar->scalar_subqueries.evaluator = {};
    OptimizerSettings required_service; required_service.services = no_scalar;
    bool required_rejected = false;
    try { BatchProbe(required_service).operator_optimization_rule_set(); }
    catch (const std::invalid_argument &error) {
        required_rejected = std::string(error.what()).find("scalar rewrite requires native constant evaluator") != std::string::npos;
    }
    check(required_rejected, "protected lowering still requires its real service despite exclusion request");
    configure({"DecimalAggregates"});
    check(optimizer.decimal_optimizations_batch().rules.empty(), "excluded Decimal group contains no placeholder");
    conf->unset_conf(key);
    refuses([&] { optimizer.decimal_optimizations_batch(); }, "DecimalAggregates");
    const std::vector<std::string> objects{"EliminateMapObjects", "CombineTypedFilters", "ObjectSerializerPruning", "ReassignLambdaVariableID"};
    configure(objects);
    check(optimizer.object_expressions_optimization_batch().rules.empty(), "four Object exclusions permit empty group");
    for (const auto &required : objects) {
        auto excluded = objects;
        excluded.erase(std::remove(excluded.begin(), excluded.end(), required), excluded.end());
        configure(excluded);
        refuses([&] { optimizer.object_expressions_optimization_batch(); }, required);
    }
    configure({"ReplaceExceptWithFilter"});
    refuses([&] { optimizer.replace_operators_batch(); }, "ReplaceExceptWithFilter");
    check(!optimizer.excluded_rules_for_assembly().count(prefix + "ReplaceExceptWithFilter"), "required missing lowering remains protected");
    auto no_window = std::make_shared<OptimizerServices>(*native); no_window->window_functions.reset();
    OptimizerSettings absent; absent.services = no_window; BatchProbe missing_backend(absent);
    auto excluded_window = missing; excluded_window.push_back("OptimizeWindowFunctions"); configure(excluded_window);
    check(missing_backend.operator_optimization_rule_set().size() == operators.size() - 1,
        "explicit exclusion precedes optional native backend construction");
    configure(missing);
    bool missing_service = false;
    try { missing_backend.operator_optimization_rule_set(); }
    catch (const std::invalid_argument &error) { missing_service = std::string(error.what()).find("native window backend") != std::string::npos; }
    check(missing_service, "native construction errors are not swallowed as inapplicability");
    conf->unset_conf(key);
    refuses([&] { optimizer.operator_optimization_rule_set(); }, "OptimizeRand");
}
class AssemblySnapshotProbe final : public Optimizer {
public:
    AssemblySnapshotProbe() : Optimizer(nullptr) {}
    mutable bool fail = false;
    std::vector<Batch> default_batches() const override {
        conf()->unset_conf("spark.sql.optimizer.excludedRules");
        if (fail) throw std::runtime_error("assembly snapshot probe");
        return {decimal_optimizations_batch()};
    }
    using Optimizer::batches;
    using Optimizer::decimal_optimizations_batch;
};
void assembly_exclusion_snapshot() {
    const auto conf = cspark::sql::internal::SQLConf::get();
    const std::string key = "spark.sql.optimizer.excludedRules";
    const std::string rule = "org.apache.spark.sql.catalyst.optimizer.DecimalAggregates";
    AssemblySnapshotProbe probe;
    conf->set_conf_string(key, rule);
    check(probe.batches().at(0).rules.empty(), "assembly freezes exclusions despite collaborator config changes");
    bool rejected = false;
    try { probe.batches(); } catch (const UnsupportedOptimizerPath &) { rejected = true; }
    check(rejected, "next assembly reads new configuration");
    conf->set_conf_string(key, rule); probe.fail = true;
    try { probe.batches(); } catch (const std::runtime_error &error) {
        check(std::string(error.what()) == "assembly snapshot probe", "assembly failure retains its error");
    }
    rejected = false;
    try { probe.decimal_optimizations_batch(); } catch (const UnsupportedOptimizerPath &) { rejected = true; }
    check(rejected, "failed assembly restores exclusion scope before independent construction");
}
void exclusion_and_flattening() {
    static_assert(std::is_abstract_v<Optimizer>);
    int a_calls = 0, b_calls = 0, c_calls = 0;
    auto a = std::make_shared<TraceRule>("optional.a", a_calls);
    auto b = std::make_shared<TraceRule>("optional.b", b_calls);
    const std::string protected_name = "org.apache.spark.sql.catalyst.optimizer.Optimizer$FinishAnalysis";
    auto required = std::make_shared<TraceRule>(protected_name, c_calls);
    using Batch = Optimizer::Batch;
    const auto strategy = Optimizer::fixed_point(7, false, "test.maximum");
    const std::vector<Batch> original{{"first", strategy, {a, required, b}}, {"removed", Optimizer::once, {a}}, {"custom empty", Optimizer::once, {}}};
    std::vector<std::pair<PlanChangeLogLevel, std::string>> logs;
    const auto configuration = cspark::sql::internal::SQLConf::get();
    const std::string exclusion_key = "spark.sql.optimizer.excludedRules";
    configuration->set_conf_string(exclusion_key, ", optional.a, missing, " + protected_name + ",optional.a, ");
    OptimizerSettings settings;
    settings.log_sink = [&](auto level, const auto &text) { logs.emplace_back(level, text); };
    CustomOptimizer opt(original, settings);
    const auto batches = opt.batches();
    check(batches.size() == 2 && batches[0].name == "first" && batches[1].name == "custom empty", "remove all occurrences and fully excluded batch, preserve pre-existing empty batch");
    check(batches[0].rules == Optimizer::RuleList({required, b}) && batches[0].strategy.max_iterations == 7 &&
        batches[0].strategy.max_iterations_setting == "test.maximum", "preserve retained order and complete strategy");
    check(logs.size() == 4 && logs[0].first == PlanChangeLogLevel::Warn, "one protected warning, two removed occurrences and one removed batch");
    opt.execute(row());
    check(a_calls == 0 && b_calls == 1 && c_calls == 1, "excluded optional rule never executes, required fixture does");
    configuration->set_conf_string(exclusion_key, "optional.b");
    const auto changed_batches = opt.batches();
    check(changed_batches.size() == original.size() &&
        changed_batches[0].rules == Optimizer::RuleList({a, required}) &&
        batches[0].rules == Optimizer::RuleList({required, b}),
        "same Optimizer reassembles from live exclusions while prior batches retain their snapshot");
    opt.execute(row());
    check(a_calls == 2 && b_calls == 1 && c_calls == 2,
        "updated exclusions change actual execution on the same Optimizer");
    configuration->unset_conf(exclusion_key);
    check(opt.batches()[0].rules == original[0].rules && opt.batches().size() == original.size(),
        "clearing exclusions restores the same Optimizer default batches");
    opt.execute(row());
    check(a_calls == 4 && b_calls == 2 && c_calls == 3,
        "clearing exclusions restores actual optional rule execution");
    CustomOptimizer unconfigured(original);
    check(unconfigured.batches().size() == original.size() && unconfigured.protected_calls == 0 && unconfigured.default_calls == 1,
        "no exclusion config returns subclass batches directly without non-excludable lookup");
    configuration->set_conf_string(exclusion_key, std::string("\x01") + " , \t,\n");
    CustomOptimizer empty_config(original);
    check(empty_config.batches().size() == original.size() && empty_config.protected_calls == 0, "Java trim and empty token semantics");
    configuration->set_conf_string(exclusion_key, "optional.a, optional.b");
    CustomOptimizer custom(original, {}, std::vector<std::string>{"optional.a"});
    check(custom.batches()[0].rules == Optimizer::RuleList({a, required}), "custom nonExcludableRules override retains exact identities");
    const auto flat = Optimizer::flatten_batches({original[0], std::vector<Batch>{original[1], original[2]}, std::vector<Batch>{}});
    check(flat.size() == 3 && flat[0].name == "first" && flat[1].name == "removed" && flat[2].rules.empty(), "one-level typed flatten preserves order and empty batches");
    const auto names = unconfigured.Optimizer::non_excludable_rules();
    check(names.size() == 16 && names.front() == protected_name && names.back() == "org.apache.spark.sql.catalyst.optimizer.Optimizer$OptimizeSubqueries", "fixed source non-excludable list");
    check(unconfigured.excluded_once_batches() == std::set<std::string>({"PartitionPruning", "RewriteSubquery", "Extract Python UDFs", "Infer Filters"}), "source Once exemptions");
    cspark::sql::internal::SQLConf::get()->set_conf_string("spark.sql.optimizer.maxIterations", "23");
    CustomOptimizer configured({}); const auto fixed = configured.optimizer_fixed_point();
    check(fixed.max_iterations == 23 && !fixed.error_on_exceed && fixed.max_iterations_setting == "spark.sql.optimizer.maxIterations", "optimizer fixed point has its source configuration and defaults");
    try { UnassembledOptimizer(settings).execute(row()); throw std::logic_error("reduced default optimizer accepted"); }
    catch (const UnsupportedOptimizerPath &) {}
    configuration->set_conf_string(exclusion_key, "missing");
    try {
        CustomOptimizer({{"invalid", Optimizer::once, {nullptr}}}).execute(row());
        throw std::logic_error("null rule accepted");
    } catch (const std::invalid_argument &e) {
        check(std::string(e.what()) == "null Catalyst rule", "exclusion preserves RuleExecutor null-rule rejection");
    }
}
void real_rule_and_validation() {
    const auto boolean = std::make_shared<And>(Literal::true_literal(), Literal::true_literal());
    auto plan = project(boolean);
    const auto simplify = std::make_shared<BooleanSimplification>();
    OptimizerSettings checked; checked.rule_executor.testing = true;
    CustomOptimizer optimizer({{"boolean", Optimizer::once, {simplify}}}, checked);
    auto optimized = std::dynamic_pointer_cast<const Project>(optimizer.execute(plan));
    check(optimized && std::dynamic_pointer_cast<const Alias>(optimized->project_list()[0])->child()->fast_equals(*Literal::true_literal()), "real rule executes under full optimizer validation");
    const auto configuration = cspark::sql::internal::SQLConf::get();
    configuration->set_conf_string("spark.sql.optimizer.excludedRules", simplify->rule_name());
    check(optimizer.execute(plan) == plan, "optional optimization disabled retains legal original plan");
    configuration->unset_conf("spark.sql.optimizer.excludedRules");
    check(optimizer.execute(plan)->fast_equals(*optimized),
        "same real Optimizer resumes BooleanSimplification after clearing exclusions");
    auto invalid = std::make_shared<Project>(Project::ProjectList{std::make_shared<AttributeReference>("missing", duckdb::LogicalType::INTEGER)}, row());
    try { optimizer.execute(invalid); throw std::logic_error("dangling input accepted"); }
    catch (const PlanValidationError &e) { check(std::string(e.what()).find("dangling") != std::string::npos, "full input validation precedes rule execution"); }
    int calls = 0;
    auto unresolved = std::make_shared<TraceRule>("fixture.unresolved", calls, [](const Plan &) {
        return std::make_shared<Project>(Project::ProjectList{UnresolvedAttribute::quoted("x")}, row());
    });
    OptimizerSettings light; light.rule_executor.full_validation = false;
    try { CustomOptimizer({{"break", Optimizer::fixed_point(1), {unresolved}}}, light).execute(plan); throw std::logic_error("unresolved result accepted"); }
    catch (const PlanValidationError &e) { check(std::string(e.what()).find("became unresolved") != std::string::npos, "lightweight validation remains active without full validation"); }
    duckdb::DuckDB db(nullptr); duckdb::Connection connection(db);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    int native_checks = 0;
    checked.grouping_type_check = [&](const auto &t) { ++native_checks; return compiler.check_grouping_type(t); };
    auto attr = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto aggregate = std::make_shared<Aggregate>(Expression::Children{attr}, Aggregate::AggregateList{attr}, std::make_shared<LocalRelation>(LogicalPlan::Attributes{attr}));
    CustomOptimizer native({}, checked);
    check(!native.validate_plan_changes(aggregate, aggregate) && native_checks == 1, "full validation consumes genuine native grouping capability");
    check(!native.validate_plan_changes_lightweight(aggregate, aggregate) && native_checks == 1, "lightweight validation preserves its distinct scope");
}
void iterations_and_once() {
    int decrements = 0;
    auto decrement = std::make_shared<TraceRule>("fixture.decrement", decrements, [](const Plan &p) -> Plan {
        const auto proj = std::dynamic_pointer_cast<const Project>(p);
        const auto alias = std::dynamic_pointer_cast<const Alias>(proj->project_list()[0]);
        const auto number = std::dynamic_pointer_cast<const Literal>(alias->child())->value().GetValue<int32_t>();
        if (number <= 0) return p;
        auto named = std::dynamic_pointer_cast<const NamedExpression>(alias->with_new_children({literal(number - 1)}));
        return std::make_shared<Project>(Project::ProjectList{named}, proj->child());
    });
    cspark::sql::internal::SQLConf::get()->set_conf_string("spark.sql.optimizer.maxIterations", "2");
    OptimizerSettings settings; settings.rule_executor.testing = true;
    CustomOptimizer probe({}, settings);
    try { CustomOptimizer({{"decrement", probe.optimizer_fixed_point(), {decrement}}}, settings).execute(project(literal(4))); throw std::logic_error("iteration limit bypassed"); }
    catch (const std::runtime_error &e) { check(std::string(e.what()).find("spark.sql.optimizer.maxIterations") != std::string::npos, "source optimizer iteration config appears in actual limit failure"); }
    check(decrements == 2, "source fixed-point limit controls actual rule execution");
    // Reassemble through the real Optimizer::batches on every execute, as Spark does.
    class LiveOptimizer final : public Optimizer {
    public:
    using Optimizer::batches;
        LiveOptimizer(std::shared_ptr<Rule<LogicalPlan>> rule, OptimizerSettings settings)
            : Optimizer(nullptr, std::move(settings)), rule_(std::move(rule)) {}
        std::vector<Batch> default_batches() const override {
            return {{"live decrement", optimizer_fixed_point(), {rule_}}};
        }
    private:
        std::shared_ptr<Rule<LogicalPlan>> rule_;
    };
    LiveOptimizer live(decrement, settings);
    const auto first_batch = live.batches().at(0);
    auto configuration = live.conf();
    configuration->set_conf_string("spark.sql.optimizer.maxIterations", "3");
    check(first_batch.strategy.max_iterations == 2 && live.batches().at(0).strategy.max_iterations == 3,
          "same Optimizer reassembles with live configuration while earlier batch retains its limit");
    decrements = 0;
    try { live.execute(project(literal(4))); throw std::logic_error("updated iteration limit bypassed"); }
    catch (const std::runtime_error &e) {
        check(std::string(e.what()).find("spark.sql.optimizer.maxIterations") != std::string::npos,
              "updated live limit retains source configuration failure");
    }
    check(decrements == 3, "same Optimizer executes the updated three-iteration budget");
    configuration->set_conf_string("spark.sql.optimizer.maxIterations", "6");
    decrements = 0;
    auto converged = std::dynamic_pointer_cast<const Project>(live.execute(project(literal(4))));
    check(bool(converged), "updated live budget retains Project shape");
    auto value = std::dynamic_pointer_cast<const Literal>(
        std::dynamic_pointer_cast<const Alias>(converged->project_list()[0])->child());
    check(value && value->value().GetValue<int32_t>() == 0 && decrements == 5,
          "same Optimizer converges after raising the live execution budget");

    int increments = 0;
    auto increment = std::make_shared<TraceRule>("fixture.increment", increments, [](const Plan &p) -> Plan {
        const auto proj = std::dynamic_pointer_cast<const Project>(p);
        const auto alias = std::dynamic_pointer_cast<const Alias>(proj->project_list()[0]);
        const auto n = std::dynamic_pointer_cast<const Literal>(alias->child())->value().GetValue<int32_t>();
        auto named = std::dynamic_pointer_cast<const NamedExpression>(alias->with_new_children({literal(n + 1)}));
        return std::make_shared<Project>(Project::ProjectList{named}, proj->child());
    });
    CustomOptimizer({{"Infer Filters", Optimizer::once, {increment}}}, settings).execute(project(literal(0)));
    check(increments == 1, "source exempt Once batch runs exactly once in testing");
    try { CustomOptimizer({{"ordinary", Optimizer::once, {increment}}}, settings).execute(project(literal(0))); throw std::logic_error("Once idempotence bypassed"); }
    catch (const std::runtime_error &e) { check(std::string(e.what()).find("idempotence is broken") != std::string::npos, "ordinary Once still enforces testing idempotence"); }
}
void cte_stats() {
    auto attr = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto source = std::make_shared<LocalRelation>(LogicalPlan::Attributes{attr});
    auto one = std::make_shared<CTERelationDef>(source, 1);
    auto ref1 = std::make_shared<CTERelationRef>(1, true, source->output(), false);
    auto two = std::make_shared<CTERelationDef>(ref1, 2);
    auto ref2 = std::make_shared<CTERelationRef>(2, true, source->output(), false);
    auto original = std::make_shared<WithCTE>(ref2, WithCTE::Definitions{one, two});
    Optimizer::UpdateCTERelationStats update;
    auto result = std::dynamic_pointer_cast<const WithCTE>(update.apply(original));
    auto first_ref = std::dynamic_pointer_cast<const CTERelationRef>(result->cte_defs()[1]->child());
    auto final_ref = std::dynamic_pointer_cast<const CTERelationRef>(result->plan());
    check(first_ref && final_ref && first_ref->stats_opt() && final_ref->stats_opt() &&
        *first_ref->stats_opt() == one->stats({}) && *final_ref->stats_opt() == result->cte_defs()[1]->stats({}), "definition-order stats flow through CTE reference chain");
    check(!ref1->stats_opt() && !ref2->stats_opt(), "original CTE descriptors unmodified");
    auto unknown = std::make_shared<CTERelationRef>(99, true, source->output(), false, Statistics(77));
    check(update.apply(unknown) == unknown && update.apply(source) == source, "unknown ref keeps existing stats and CTE-free root is untouched");
    auto subroot = std::make_shared<Subquery>(original, false);
    check(update.apply(subroot) == subroot, "Subquery root bypasses stats update");
    auto scalar = std::make_shared<ScalarSubquery>(ref1);
    auto embedded = std::make_shared<WithCTE>(project(scalar), WithCTE::Definitions{one});
    auto nested = std::dynamic_pointer_cast<const WithCTE>(update.apply(embedded));
    auto nested_project = std::dynamic_pointer_cast<const Project>(nested->plan());
    auto updated_scalar = std::dynamic_pointer_cast<const ScalarSubquery>(std::dynamic_pointer_cast<const Alias>(nested_project->project_list()[0])->child());
    check(updated_scalar && std::dynamic_pointer_cast<const CTERelationRef>(updated_scalar->plan())->stats_opt().has_value(), "CTE stats map explicitly crosses expression subquery boundary");
    check(update.apply(ref1) == ref1, "statistics map is fresh for every apply");
}
}
int main() {
    try {
        cspark::test::initialize_planner_conf();
        using Conf = cspark::sql::internal::SQLConf;
        for (const auto scenario : {inherited_configuration_scope, native_batch_assembly,
                 explicit_native_assembly_exclusions, assembly_exclusion_snapshot,
                 exclusion_and_flattening, real_rule_and_validation, iterations_and_once, cte_stats}) {
            Conf::with_existing_conf(std::make_shared<Conf>(), scenario);
        }
    }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
