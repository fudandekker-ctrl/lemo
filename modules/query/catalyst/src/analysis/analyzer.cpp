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
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/resolve_commands_with_if_exists.hpp"
#include "lemo/catalyst/analysis/eliminate_event_time_watermark.hpp"
#include "lemo/catalyst/analysis/update_outer_references.hpp"
#include "lemo/catalyst/analysis/lookup_functions.hpp"
#include "lemo/catalyst/analysis/keep_legacy_outputs.hpp"
#include "lemo/catalyst/analysis/cte_substitution.hpp"
#include "lemo/catalyst/analysis/windows_substitution.hpp"
#include "lemo/catalyst/analysis/eliminate_unions.hpp"
#include "lemo/catalyst/analysis/eliminate_lazy_expression.hpp"
#include "lemo/catalyst/analysis/pull_out_nondeterministic.hpp"
#include "lemo/catalyst/analysis/cleanup_aliases.hpp"
#include "lemo/catalyst/analysis/remove_temp_resolved_column.hpp"
#include "lemo/catalyst/analysis/update_attribute_nullability.hpp"
#include "lemo/catalyst/analysis/analyzer_resolution_services.hpp"
#include "lemo/catalyst/analysis/resolve_catalogs.hpp"
#include "lemo/catalyst/analysis/resolve_relations.hpp"
#include "lemo/catalyst/analysis/add_metadata_columns.hpp"
#include "lemo/catalyst/analysis/deduplicate_relations.hpp"
#include "lemo/catalyst/analysis/resolve_references.hpp"
#include "lemo/catalyst/analysis/resolve_lateral_column_alias_reference.hpp"
#include "lemo/catalyst/analysis/resolve_expressions_with_name_placeholders.hpp"
#include "lemo/catalyst/analysis/resolve_up_cast.hpp"
#include "lemo/catalyst/analysis/resolve_grouping_analytics.hpp"
#include "lemo/catalyst/analysis/resolve_unpivot.hpp"
#include "lemo/catalyst/analysis/resolve_row_level_command_assignments.hpp"
#include "lemo/catalyst/analysis/rewrite_update_table.hpp"
#include "lemo/catalyst/analysis/rewrite_merge_into_table.hpp"
#include "lemo/catalyst/analysis/resolve_ordinal_in_order_by_and_group_by.hpp"
#include "lemo/catalyst/analysis/extract_generator.hpp"
#include "lemo/catalyst/analysis/resolve_generate.hpp"
#include "lemo/catalyst/analysis/resolve_functions.hpp"
#include "lemo/catalyst/analysis/resolve_aliases.hpp"
#include "lemo/catalyst/analysis/resolve_subquery.hpp"
#include "lemo/catalyst/analysis/resolve_subquery_column_aliases.hpp"
#include "lemo/catalyst/analysis/resolve_window_order.hpp"
#include "lemo/catalyst/analysis/resolve_window_frame.hpp"
#include "lemo/catalyst/analysis/resolve_natural_and_using_join.hpp"
#include "lemo/catalyst/analysis/extract_window_expressions.hpp"
#include "lemo/catalyst/analysis/global_aggregates.hpp"
#include "lemo/catalyst/analysis/resolve_aggregate_functions.hpp"
#include "lemo/catalyst/analysis/resolve_inline_tables.hpp"
#include "lemo/catalyst/analysis/resolve_lambda_variables.hpp"
#include "lemo/catalyst/analysis/resolve_time_zone.hpp"
#include "lemo/catalyst/analysis/resolve_binary_arithmetic.hpp"
#include "lemo/catalyst/analysis/resolve_union.hpp"
#include "lemo/catalyst/analysis/parameters.hpp"
#include "lemo/catalyst/analysis/plan_with_unresolved_identifier.hpp"
#include "lemo/catalyst/expressions/alias_helper.hpp"
#include "lemo/catalyst/expressions/eval_helper.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include <duckdb/common/types/timestamp.hpp>
#include "lemo/catalyst/analysis/resolve_with_cte.hpp"
#include "lemo/catalyst/analysis/resolve_update_event_time_watermark_column.hpp"
#include "lemo/catalyst/analysis/datetime_operations.hpp"
#include <algorithm>
namespace lemo::catalyst {
Analyzer::BaseGCArgs Analyzer::prepare_base(PlanningOwnerAccess &access,
    PlanningBorrow<const CatalogManager> catalog, AnalyzerSettings settings) {
    auto checks = CheckAnalysis::prepare_base(access, settings.subquery_validation, settings.check_analysis);
    auto stored = FieldCodec<AnalyzerSettings>::store(access, std::move(settings));
    auto random_seed = NodeFactory<ResolveRandomSeed>::make(access);
    return {std::move(checks), {access.member(catalog), std::move(stored), access.member(random_seed)}};
}

Analyzer::Batch Analyzer::substitution_batch() const {
    CTESubstitutionSettings cte{configuration().resolver_guard.legacy_cte_precedence_policy,
        configuration().resolver_guard.legacy_inline_cte_in_commands,
        configuration().single_pass_resolver.name_scope.name_comparator};
    return {"Substitution", analyzer_fixed_point(), {
        [&] { auto access = CurrentAccess::get(); return NodeFactory<OptimizeUpdateFields>::make(access, configuration().update_fields_binder); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<CTESubstitution>::make(access, std::move(cte)); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<WindowsSubstitution>::make(access); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateUnions>::make(access); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<SubstituteUnresolvedOrdinals>::make(access, configuration().unresolved_ordinals); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateLazyExpression>::make(access); }()}};
}
Analyzer::Batch Analyzer::disable_hints_batch() const {
    if (!configuration().hint_error_handler) throw UnsupportedAnalysisPath("Analyzer requires HintErrorHandler");
    return {"Disable Hints", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveHints::DisableHints>::make(access, configuration().hint_error_handler, configuration().hints.disable_hints); }()}};
}
Analyzer::Batch Analyzer::hints_batch() const {
    if (!configuration().hint_error_handler) throw UnsupportedAnalysisPath("Analyzer requires HintErrorHandler");
    auto hints = configuration().hints;
    hints.resolver = configuration().single_pass_resolver.name_scope.name_comparator;
    std::vector<PlanningBorrow<const Rule<LogicalPlan>>> rules{
        [&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveHints::ResolveJoinStrategyHints>::make(access, configuration().hint_error_handler, hints); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveHints::ResolveCoalesceHints>::make(access, std::move(hints)); }()};
    const auto extensions = hint_resolution_rules();
    rules.insert(rules.end(), extensions.begin(), extensions.end());
    return {"Hints", analyzer_fixed_point(), std::move(rules)};
}
Analyzer::Batch Analyzer::remove_unresolved_hints_batch() const {
    if (!configuration().hint_error_handler) throw UnsupportedAnalysisPath("Analyzer requires HintErrorHandler");
    return {"Remove Unresolved Hints", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveHints::RemoveAllHints>::make(access, configuration().hint_error_handler); }()}};
}
Analyzer::Batch Analyzer::keep_legacy_outputs_batch() const {
    return {"Keep Legacy Outputs", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<KeepLegacyOutputs>::make(access, configuration().legacy_keep_command_output_schema); }()}};
}
Analyzer::Batch Analyzer::simple_sanity_check_batch() const {
    auto manager = catalog_manager();
    const auto &settings = configuration().single_pass_resolver;
    if (configuration().resolution_services) {
        const auto &native = resolution_services();
        return {"Simple Sanity Check", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<LookupFunctions>::make(access, manager, native.relations, native.functions,
            configuration().resolver_guard.case_sensitive_analysis, settings.lookup_catalog); }()}};
    }
    auto relations = [&] { auto access = CurrentAccess::get(); return NodeFactory<RelationResolution>::make(access, manager, settings.name_scope.name_comparator, settings.lookup_catalog); }();
    auto functions = [&] { auto access = CurrentAccess::get(); return NodeFactory<FunctionResolution>::make(access, manager, relations, configuration().internal_function_registry, settings.lookup_catalog); }();
    return {"Simple Sanity Check", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<LookupFunctions>::make(access, manager, std::move(relations), std::move(functions),
        configuration().resolver_guard.case_sensitive_analysis, settings.lookup_catalog); }()}};
}
Analyzer::Batch Analyzer::nondeterministic_batch() const {
    return {"Nondeterministic", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<PullOutNondeterministic>::make(access); }()}};
}
Analyzer::Batch Analyzer::cleanup_batch() const {
    return {"Cleanup", analyzer_fixed_point(), {[&] { auto access = CurrentAccess::get(); return NodeFactory<CleanupAliases>::make(access); }()}};
}
std::vector<Analyzer::Batch> Analyzer::early_batches() const {
    return {substitution_batch(), disable_hints_batch(), hints_batch(), simple_sanity_check_batch(), keep_legacy_outputs_batch()};
}
// Analyzer.scala:415-514. Assemble before RuleExecutor executes any rule.
std::vector<Analyzer::Batch> Analyzer::batches() const {
    auto result = early_batches();
    result.push_back(resolution_batch());
    result.push_back(remove_temp_resolved_column_batch());
    result.push_back(post_hoc_resolution_batch());
    result.push_back(remove_unresolved_hints_batch());
    result.push_back(nondeterministic_batch());
    result.push_back(scala_udf_null_handling_batch());
    result.push_back(udf_batch());
    result.push_back(dml_rewrite_batch());
    result.push_back(subquery_batch());
    result.push_back(cleanup_batch());
    result.push_back(handle_special_command_batch());
    result.push_back(remove_watermark_for_batch_query_batch());
    if (configuration().resolution_services)
        result.erase(std::remove_if(result.begin(), result.end(), [](const Batch &batch) { return batch.rules.empty(); }), result.end());
    return result;
}
// These are original batch assembly boundaries, never placeholder rules.
// The native read assembly requires its query-owned capabilities and mandatory
// pre/post input proof; without those, the incomplete general chain refuses.
AnalyzerResolutionServices::Arguments Analyzer::resolution_services() const {
    if (!configuration().resolution_services)
        throw UnsupportedAnalysisPath("Analyzer Resolution batch: complete source rule sequence unavailable");
    if (configuration().hybrid_analyzer.single_pass_resolver_enabled || configuration().hybrid_analyzer.dual_run_enabled)
        throw UnsupportedAnalysisPath("native read Analyzer requires the qualified fixed-point path");
    const auto s = configuration().resolution_services->values();
    if (!s.validate_read_plan || !s.columns.name_comparator || !s.relations || !s.functions || !s.collation || !s.default_collation ||
        !s.collation_type_casts || !s.cast || !s.implicit_casts)
        throw UnsupportedAnalysisPath("Analyzer query-owned native resolution capabilities are incomplete");
    if (conf()->ansi_enabled() ? !s.ansi_string_promotion : !s.string_promotion)
        throw UnsupportedAnalysisPath("Analyzer native string promotion provider unavailable for current ANSI mode");
    if (bool(s.inline_table_types) != bool(s.inline_table_evaluator))
        throw UnsupportedAnalysisPath("Analyzer inline table capabilities require both type binding and evaluation");
    return s;
}
LogicalPlan::Ptr Analyzer::execute_same_context(const Ptr &plan) const {
    if (!configuration().resolution_services) return RuleExecutor<LogicalPlan>::execute(plan);
    const auto &s = resolution_services();
    auto read_input = plan;
    if (conf()->ansi_enabled()) {
        auto access = CurrentAccess::get();
        const auto date_fields = NodeFactory<AnsiGetDateFieldOperations>::make(access, s.cast);
        // The input proof must admit the DATE preparation that this source
        // rule performs later in the real Resolution batch. Validate a private
        // immutable view, including subqueries, without evaluating the child
        // or changing the actual plan's rule order. The output proof below
        // still checks the real result, so missed preparation cannot escape.
        const auto prepare_date_fields = date_fields->transform();
        read_input = plan->transform_up_with_subqueries([&](const Ptr &node) -> std::optional<Ptr> {
            return node->transform_expressions_up(prepare_date_fields);
        });
    }
    s.validate_read_plan(read_input);
    auto result = RuleExecutor<LogicalPlan>::execute(plan);
    s.validate_read_plan(result);
    return result;
}
std::vector<PlanningBorrow<const Rule<LogicalPlan>>> Analyzer::type_coercion_rules() const {
    const auto &s = resolution_services();
    std::vector<PlanningBorrow<const Rule<LogicalPlan>>> result;
    if (s.unpivot_type) result.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<UnpivotCoercion>::make(access, s.unpivot_type, s.cast); }());
    if (s.set_operation_type) result.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<WidenSetOperationTypes>::make(access, s.set_operation_type, s.cast); }());
    // ProcedureArgumentCoercion has no producer in the verified read domain.
    CombinedTypeCoercionRule::Rules combined{s.collation_type_casts};
    if (s.in) combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<InConversion>::make(access, s.in); }());
    const bool ansi = conf()->ansi_enabled();
    if (ansi) combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<AnsiPromoteStrings>::make(access, s.ansi_string_promotion); }());
    else combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<PromoteStrings>::make(access, s.string_promotion); }());
    // Missing DecimalPrecision/BooleanEquality domains are excluded by the
    // mandatory native same-type comparison proof, never by resolved() alone.
    if (s.function_arguments) combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<FunctionArgumentConversion>::make(access, s.function_arguments); }());
    if (s.concat) combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ConcatCoercion>::make(access, s.concat); }());
    // MapZipWith/Elt producers are outside the verified native read domain.
    if (s.case_when) combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<CaseWhenCoercion>::make(access, s.case_when); }());
    if (s.if_expression) combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<IfCoercion>::make(access, s.if_expression); }());
    if (s.stack) combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<StackCoercion>::make(access, s.stack); }());
    if (s.division) combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Division>::make(access, s.division); }());
    if (s.integral_division) combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<IntegralDivision>::make(access, s.integral_division); }());
    combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ImplicitTypeCasts>::make(access, s.implicit_casts); }());
    if (ansi) combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<AnsiDateTimeOperations>::make(access, s.cast); }());
    else combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<DateTimeOperations>::make(access, s.cast); }());
    if (s.window_frame) combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<WindowFrameCoercion>::make(access, s.window_frame); }());
    if (!ansi && s.string_literal) combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<StringLiteralCoercion>::make(access, s.string_literal); }());
    if (ansi) combined.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<AnsiGetDateFieldOperations>::make(access, s.cast); }());
    if (ansi) result.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<AnsiCombinedTypeCoercionRule>::make(access, std::move(combined)); }());
    else result.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<CombinedTypeCoercionRule>::make(access, std::move(combined)); }());
    return result;
}
class Analyzer::ResolveIdentifierClause final : public Rule<LogicalPlan>, private AliasHelper {
    class EarlyBatches final : public RuleExecutor<LogicalPlan> {
        friend struct NodeFactory<EarlyBatches>;
        using GCArgs = cppgc::Member<const Analyzer>;
        static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const Analyzer> analyzer) {
            return access.member(analyzer);
        }
    public:
        EarlyBatches(PlanningOwnerAccess &access, GCArgs &&analyzer) noexcept
            : RuleExecutor(access), analyzer_(analyzer) {}
        void Trace(cppgc::Visitor *visitor) const override {
            RuleExecutor::Trace(visitor);
            visitor->Trace(analyzer_);
        }
    protected:
        std::string name() const override { return "ResolveIdentifierClause early batches"; }
        std::vector<Batch> batches() const override {
            return CurrentAccess::get().local(analyzer_)->early_batches();
        }
    private:
        cppgc::Member<const Analyzer> analyzer_;
    };

    friend struct NodeFactory<ResolveIdentifierClause>;
    using GCArgs = std::tuple<std::string, cppgc::Member<const Analyzer>>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const Analyzer> analyzer) {
        return {"org.apache.spark.sql.catalyst.analysis.ResolveIdentifierClause", access.member(analyzer)};
    }
public:
    ResolveIdentifierClause(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(std::get<0>(args))), analyzer_(std::get<1>(args)) {}
    void Trace(cppgc::Visitor *visitor) const override {
        Rule::Trace(visitor);
        visitor->Trace(analyzer_);
    }
    Ptr apply(const Ptr &plan) const override {
        return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::UNRESOLVED_IDENTIFIER);
        }, unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
            auto access = CurrentAccess::get();
            const auto wrapped = access.cast<const PlanWithUnresolvedIdentifier>(node);
            if (!wrapped || !wrapped->identifier_expr()->resolved() || !wrapped->children_resolved()) return {};
            const auto original = wrapped->identifier_expr();
            const auto expression = trim_aliases(EvalHelper::prepare_for_eval(original));
            const auto reject = [&](const std::string &reason, std::map<std::string, std::string> parameters) {
                parameters.emplace("name", "IDENTIFIER");
                parameters.emplace("expr", original->sql());
                throw AnalysisException("NOT_A_CONSTANT_STRING." + reason, "", std::move(parameters),
                    original->origin(), "IDENTIFIER requires a non-null constant string");
            };
            if (!expression->foldable()) reject("NOT_CONSTANT", {});
            if (expression->data_type().id() != duckdb::LogicalTypeId::VARCHAR)
                reject("WRONG_TYPE", {{"dataType", expression->data_type().ToString()}});
            const auto analyzer = access.local(analyzer_);
            const auto value = analyzer->evaluate_constant(expression);
            if (value.IsNull()) reject("NULL", {});
            const auto parser = analyzer->configuration().hints.parse_multipart_identifier;
            if (!parser) throw UnsupportedAnalysisPath("ResolveIdentifierClause multipart identifier parser unavailable");
            const auto replacement = wrapped->plan_builder()(parser(value.GetValue<std::string>()),
                wrapped->children().to_vector());
            if (analyzer->configuration().resolution_services)
                analyzer->resolution_services().validate_read_plan(replacement);
            return NodeFactory<EarlyBatches>::make(access, analyzer)->execute(replacement);
        });
    }
private:
    cppgc::Member<const Analyzer> analyzer_;
};

Analyzer::Batch Analyzer::resolution_batch() const {
    const auto &s = resolution_services();
    auto manager = catalog_manager();
    auto aggregates = [&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveAggregateFunctions>::make(access, s.collation); }();
    auto access = CurrentAccess::get();
    using AnalyzerCapture = std::tuple<PlanningBorrow<const Analyzer>>;
    auto execute = ResolveSubquery::ExecuteSameContext::make(access, AnalyzerCapture{local_self<Analyzer>()},
        [](PlanningOwnerAccess &, const AnalyzerCapture &values, const Ptr &child) {
            return std::get<0>(values)->execute_same_context(child);
        });
    auto subqueries = NodeFactory<ResolveSubquery>::make(access, execute);
    auto check_view = ViewResolution::CheckChild::make(access, AnalyzerCapture{local_self<Analyzer>()},
        [](PlanningOwnerAccess &, const AnalyzerCapture &values, const Ptr &child) {
            std::get<0>(values)->check_analysis(child);
        });
    using TimestampCapture = std::tuple<PlanningBorrow<const Analyzer>, decltype(s.snapshot_clock)>;
    const auto evaluate_timestamp = ResolveRelations::EvaluateTimestamp::make(access,
        TimestampCapture{local_self<Analyzer>(), s.snapshot_clock},
        [](PlanningOwnerAccess &owner, const TimestampCapture &values, Expression::Ptr expression) -> int64_t {
            auto prepared = EvalHelper::prepare_for_eval(expression);
            if (prepared->tree_pattern_bits().contains_pattern(TreePattern::CURRENT_LIKE)) {
                const auto clock = std::get<1>(values);
                if (!clock) throw UnsupportedAnalysisPath("TimeTravelSpec query clock is unavailable");
                prepared = clock(prepared);
            }
            if (!prepared->foldable() || !prepared->deterministic() || !prepared->references().empty())
                throw UnsupportedAnalysisPath("TimeTravelSpec requires a bound constant timestamp");
            const auto analyzer = std::get<0>(values);
            const auto invalid_timestamp = [&] {
                return AnalysisException("INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.INPUT", "42K0E",
                    {{"expr", expression->sql()}}, expression->origin(), "Invalid timestamp for time travel");
            };
            if (prepared->data_type().id() != duckdb::LogicalTypeId::TIMESTAMP_TZ) {
                const auto bind_cast = analyzer->configuration().single_pass_resolver.expression_types.bind_cast;
                if (!bind_cast)
                    throw UnsupportedAnalysisPath("TimeTravelSpec requires a session-qualified native timestamp cast");
                const auto request = NodeFactory<Cast>::make(owner, prepared, duckdb::LogicalType::TIMESTAMP_TZ, CastMode::Try);
                const auto cast = bind_cast(request, analyzer->conf()->session_local_time_zone());
                if (!cast || !cast->resolved() || !cast->is_try_cast() || !cast->binding_matches_input() ||
                    cast->data_type().id() != duckdb::LogicalTypeId::TIMESTAMP_TZ ||
                    !cast->child()->fast_equals(*prepared))
                    throw invalid_timestamp();
                prepared = cast;
            }
            const auto value = analyzer->evaluate_constant(prepared);
            if (value.IsNull()) throw invalid_timestamp();
            const auto timestamp = value.GetValue<duckdb::timestamp_tz_t>();
            if (!timestamp.IsFinite()) throw invalid_timestamp();
            return timestamp.value;
        });
    std::vector<PlanningBorrow<const Rule<LogicalPlan>>> rules{
        [&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveCatalogs>::make(access, manager, configuration().single_pass_resolver.lookup_catalog); }(),
        // Insert/partition/DDL producers are rejected by the read verifier.
        [&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveRelations>::make(access, s.relations, execute, check_view, evaluate_timestamp); }(), [&] { auto access = CurrentAccess::get(); return NodeFactory<AddMetadataColumns>::make(access); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<DeduplicateRelations>::make(access); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveReferences>::make(access, manager, s.columns, s.collation); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveLateralColumnAliasReference>::make(access, s.columns.lateral_column_alias_implicit_enabled); }(),
        [&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveExpressionsWithNamePlaceholders>::make(access); }()};
    if (s.up_cast) rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveUpCast>::make(access, s.up_cast); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveGroupingAnalytics>::make(access, manager, s.columns, aggregates, false, subqueries); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveUnpivot>::make(access); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveOrdinalInOrderByAndGroupBy>::make(access); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ExtractGenerator>::make(access, conf()->max_to_string_fields()); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveGenerate>::make(access); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveFunctions>::make(access, s.functions, s.named_struct); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveAliases>::make(access, s.collation); }());
    rules.push_back(subqueries);
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveSubqueryColumnAliases>::make(access); }());
    rules.push_back(s.default_collation);
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveWindowOrder>::make(access); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveWindowFrame>::make(access); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveNaturalAndUsingJoin>::make(access, s.columns.name_comparator); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ExtractWindowExpressions>::make(access); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<GlobalAggregates>::make(access); }());
    rules.push_back(aggregates);
    if (s.inline_table_types) rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveInlineTables>::make(access, s.inline_table_types, s.inline_table_evaluator); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveLambdaVariables>::make(access, ResolveLambdaVariables::Options{
        configuration().resolver_guard.case_sensitive_analysis, false}); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveTimeZone>::make(access, ResolveTimeZone::ZoneProvider::make(access, std::tuple<>{}, [](PlanningOwnerAccess &, const std::tuple<> &) { return sql::internal::SQLConf::get()->session_local_time_zone(); })); }());
    rules.push_back(resolve_random_seed_rule());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveBinaryArithmetic>::make(access); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveUnion>::make(access, ResolveUnion::Options{
        configuration().resolver_guard.case_sensitive_analysis}, s.named_struct); }());
    rules.push_back(NodeFactory<ResolveRowLevelCommandAssignments>::make(access));
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<MoveParameterizedQueriesDown>::make(access); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<BindParameters>::make(access); }());
    rules.push_back(NodeFactory<ResolveIdentifierClause>::make(access, local_self<Analyzer>()));
    auto types = type_coercion_rules();
    rules.insert(rules.end(), types.begin(), types.end());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveWithCTE>::make(access); }());
    rules.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveUpdateEventTimeWatermarkColumn>::make(access); }());
    auto extended = extended_resolution_rules();
    rules.insert(rules.end(), extended.begin(), extended.end());
    return {"Resolution", analyzer_fixed_point(), std::move(rules)};
}
Analyzer::Batch Analyzer::remove_temp_resolved_column_batch() const {
    return {"Remove TempResolvedColumn", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<RemoveTempResolvedColumn>::make(access); }()}};
}
Analyzer::Batch Analyzer::post_hoc_resolution_batch() const {
    std::vector<PlanningBorrow<const Rule<LogicalPlan>>> rules{[&] { auto access = CurrentAccess::get(); return NodeFactory<ResolveCommandsWithIfExists>::make(access); }()};
    const auto extensions=post_hoc_resolution_rules();
    rules.insert(rules.end(),extensions.begin(),extensions.end());
    return {"Post-Hoc Resolution",once,std::move(rules)};
}
Analyzer::Batch Analyzer::scala_udf_null_handling_batch() const {
    if (!configuration().resolution_services) throw UnsupportedAnalysisPath("Analyzer ScalaUDF Null Handling batch: native UDF/nullability adaptation unavailable");
    (void)resolution_services();
    // No ScalaUDF producer is admitted before/after this execution. Do not
    // register HandleNullInputsForUDF as an identity stand-in.
    return {"ScalaUDF Null Handling", analyzer_fixed_point(), {[&] { auto access = CurrentAccess::get(); return NodeFactory<UpdateAttributeNullability>::make(access); }()}};
}
Analyzer::Batch Analyzer::udf_batch() const {
    if (!configuration().resolution_services) throw UnsupportedAnalysisPath("Analyzer UDF batch: native UDF binding adaptation unavailable");
    (void)resolution_services();
    return {"UDF", once, {}};
}
Analyzer::Batch Analyzer::dml_rewrite_batch() const {
    if (!configuration().resolution_services) throw UnsupportedAnalysisPath("Analyzer DML rewrite batch: source row-level rewrites unavailable");
    (void)resolution_services();
    auto access = CurrentAccess::get();
    return {"DML rewrite", analyzer_fixed_point(), {NodeFactory<RewriteUpdateTable>::make(access),
        NodeFactory<RewriteMergeIntoTable>::make(access)}};
}
Analyzer::Batch Analyzer::subquery_batch() const {
    return {"Subquery", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<UpdateOuterReferences>::make(access); }()}};
}
Analyzer::Batch Analyzer::remove_watermark_for_batch_query_batch() const {
    return {"Remove watermark for batch query",once,{[&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateEventTimeWatermark>::make(access); }()}};
}
LogicalPlan::Ptr Analyzer::execute_and_check(const Ptr &plan, const QueryPlanningTracker &tracker) const {
    if (!plan) throw std::invalid_argument("null Analyzer plan");
    // Native capability proof is currently qualified only for the fixed-point
    // path. Validate assembly before Hybrid may select another resolver, even
    // for an already-analyzed marker or an incomplete services object.
    if (configuration().resolution_services) (void)resolution_services();
    if (plan->analyzed()) {
        // The source marker avoids re-analysis, but is not evidence that an
        // arbitrary caller's tree belongs to this native backend/domain.
        if (configuration().resolution_services) resolution_services().validate_read_plan(plan);
        return plan;
    }
    return AnalysisHelperContext::mark_in_analyzer([&] {
        auto hybrid_settings = configuration().hybrid_analyzer;
        // One query-owned RuleExecutor snapshot applies to both paths.
        hybrid_settings.resolver_runner.rule_executor = configuration().rule_executor;
        auto access = CurrentAccess::get();
        auto guard = NodeFactory<ResolverGuard>::make(access, catalog_manager(), configuration().resolver_guard);
        auto resolver = NodeFactory<Resolver>::make(access, catalog_manager(), single_pass_resolver_extensions(),
            single_pass_metadata_resolver_extensions(), configuration().single_pass_resolver);
        auto hybrid = NodeFactory<HybridAnalyzer>::make(access, local_self<Analyzer>(), std::move(guard), std::move(resolver),
            std::vector<CheckAnalysis::ExtendedCheck>{}, true, std::move(hybrid_settings));
        return hybrid->apply(plan, tracker);
    });
}
} // namespace lemo::catalyst
