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
#include "cspark/catalyst/analysis/resolve_commands_with_if_exists.hpp"
#include "cspark/catalyst/analysis/eliminate_event_time_watermark.hpp"
#include "cspark/catalyst/analysis/update_outer_references.hpp"
#include "cspark/catalyst/analysis/lookup_functions.hpp"
#include "cspark/catalyst/analysis/keep_legacy_outputs.hpp"
#include "cspark/catalyst/analysis/cte_substitution.hpp"
#include "cspark/catalyst/analysis/windows_substitution.hpp"
#include "cspark/catalyst/analysis/eliminate_unions.hpp"
#include "cspark/catalyst/analysis/eliminate_lazy_expression.hpp"
#include "cspark/catalyst/analysis/pull_out_nondeterministic.hpp"
#include "cspark/catalyst/analysis/cleanup_aliases.hpp"
#include "cspark/catalyst/analysis/remove_temp_resolved_column.hpp"
namespace cspark::catalyst {
Analyzer::Batch Analyzer::substitution_batch() const {
    CTESubstitutionSettings cte;
    cte.precedence_policy = configuration_.resolver_guard.legacy_cte_precedence_policy;
    cte.legacy_inline_cte_in_commands = configuration_.resolver_guard.legacy_inline_cte_in_commands;
    cte.resolver = configuration_.single_pass_resolver.name_scope.name_comparator;
    return {"Substitution", analyzer_fixed_point(), {
        std::make_shared<OptimizeUpdateFields>(configuration_.update_fields_binder),
        std::make_shared<CTESubstitution>(std::move(cte)),
        std::make_shared<WindowsSubstitution>(),
        std::make_shared<EliminateUnions>(),
        std::make_shared<SubstituteUnresolvedOrdinals>(configuration_.unresolved_ordinals),
        std::make_shared<EliminateLazyExpression>()}};
}
Analyzer::Batch Analyzer::disable_hints_batch() const {
    if (!configuration_.hint_error_handler) throw UnsupportedAnalysisPath("Analyzer requires HintErrorHandler");
    return {"Disable Hints", once, {std::make_shared<ResolveHints::DisableHints>(*configuration_.hint_error_handler, configuration_.hints.disable_hints)}};
}
Analyzer::Batch Analyzer::hints_batch() const {
    if (!configuration_.hint_error_handler) throw UnsupportedAnalysisPath("Analyzer requires HintErrorHandler");
    auto hints = configuration_.hints;
    hints.resolver = configuration_.single_pass_resolver.name_scope.name_comparator;
    std::vector<std::shared_ptr<const Rule<LogicalPlan>>> rules{
        std::make_shared<ResolveHints::ResolveJoinStrategyHints>(*configuration_.hint_error_handler, hints),
        std::make_shared<ResolveHints::ResolveCoalesceHints>(std::move(hints))};
    const auto extensions = hint_resolution_rules();
    rules.insert(rules.end(), extensions.begin(), extensions.end());
    return {"Hints", analyzer_fixed_point(), std::move(rules)};
}
Analyzer::Batch Analyzer::remove_unresolved_hints_batch() const {
    if (!configuration_.hint_error_handler) throw UnsupportedAnalysisPath("Analyzer requires HintErrorHandler");
    return {"Remove Unresolved Hints", once, {std::make_shared<ResolveHints::RemoveAllHints>(*configuration_.hint_error_handler)}};
}
Analyzer::Batch Analyzer::keep_legacy_outputs_batch() const {
    return {"Keep Legacy Outputs", once, {std::make_shared<KeepLegacyOutputs>(configuration_.legacy_keep_command_output_schema)}};
}
Analyzer::Batch Analyzer::simple_sanity_check_batch() const {
    auto manager = catalog_manager();
    const auto &settings = configuration_.single_pass_resolver;
    auto relations = std::make_shared<RelationResolution>(manager, settings.name_scope.name_comparator, settings.lookup_catalog);
    auto functions = std::make_shared<FunctionResolution>(manager, relations, configuration_.internal_function_registry, settings.lookup_catalog);
    return {"Simple Sanity Check", once, {std::make_shared<LookupFunctions>(manager, std::move(relations), std::move(functions),
        configuration_.resolver_guard.case_sensitive_analysis, settings.lookup_catalog)}};
}
Analyzer::Batch Analyzer::nondeterministic_batch() const {
    return {"Nondeterministic", once, {std::make_shared<PullOutNondeterministic>()}};
}
Analyzer::Batch Analyzer::cleanup_batch() const {
    return {"Cleanup", analyzer_fixed_point(), {std::make_shared<CleanupAliases>()}};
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
    return result;
}
// These are batch assembly boundaries, never executable placeholder rules.
// Keep the default chain unavailable until each source batch is implemented.
Analyzer::Batch Analyzer::resolution_batch() const {
    throw UnsupportedAnalysisPath("Analyzer Resolution batch: complete source rule sequence unavailable");
}
Analyzer::Batch Analyzer::remove_temp_resolved_column_batch() const {
    return {"Remove TempResolvedColumn", once, {std::make_shared<RemoveTempResolvedColumn>()}};
}
Analyzer::Batch Analyzer::post_hoc_resolution_batch() const {
    std::vector<std::shared_ptr<const Rule<LogicalPlan>>> rules{std::make_shared<ResolveCommandsWithIfExists>()};
    const auto extensions=post_hoc_resolution_rules();
    rules.insert(rules.end(),extensions.begin(),extensions.end());
    return {"Post-Hoc Resolution",once,std::move(rules)};
}
Analyzer::Batch Analyzer::scala_udf_null_handling_batch() const {
    throw UnsupportedAnalysisPath("Analyzer ScalaUDF Null Handling batch: native UDF/nullability adaptation unavailable");
}
Analyzer::Batch Analyzer::udf_batch() const {
    throw UnsupportedAnalysisPath("Analyzer UDF batch: native UDF binding adaptation unavailable");
}
Analyzer::Batch Analyzer::dml_rewrite_batch() const {
    throw UnsupportedAnalysisPath("Analyzer DML rewrite batch: source row-level rewrites unavailable");
}
Analyzer::Batch Analyzer::subquery_batch() const {
    return {"Subquery", once, {std::make_shared<UpdateOuterReferences>()}};
}
Analyzer::Batch Analyzer::remove_watermark_for_batch_query_batch() const {
    return {"Remove watermark for batch query",once,{std::make_shared<EliminateEventTimeWatermark>()}};
}
LogicalPlan::Ptr Analyzer::execute_and_check(const Ptr &plan, QueryPlanningTracker &tracker) const {
    if (!plan) throw std::invalid_argument("null Analyzer plan");
    if (plan->analyzed()) return plan;
    return AnalysisHelperContext::mark_in_analyzer([&] {
        auto hybrid_settings = configuration_.hybrid_analyzer;
        // One query-owned RuleExecutor snapshot applies to both paths.
        hybrid_settings.resolver_runner.rule_executor = settings();
        HybridAnalyzer hybrid(*this, std::make_shared<ResolverGuard>(catalog_manager(), configuration_.resolver_guard),
            std::make_shared<Resolver>(catalog_manager(), single_pass_resolver_extensions(),
                single_pass_metadata_resolver_extensions(), configuration_.single_pass_resolver),
            std::vector<CheckAnalysis::ExtendedCheck>{}, true, std::move(hybrid_settings));
        return hybrid.apply(plan, tracker);
    });
}
} // namespace cspark::catalyst
