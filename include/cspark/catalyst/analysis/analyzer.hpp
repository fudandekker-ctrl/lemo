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
#pragma once
#include "cspark/catalyst/analysis/resolve_random_seed.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/analysis/resolve_hints.hpp"
#include "cspark/catalyst/analysis/substitute_unresolved_ordinals.hpp"
#include "cspark/catalyst/optimizer/update_fields.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/plans/logical/logical_plan_integrity.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/analysis/resolver/hybrid_analyzer.hpp"
namespace cspark::catalyst {
class CatalogManager;
struct AnalyzerResolutionServices;
class ResolverExtension;
struct AnalyzerSettings {
    RuleExecutorSettings rule_executor;
    HybridAnalyzerSettings hybrid_analyzer;
    ResolverGuardSettings resolver_guard;
    ResolverSettings single_pass_resolver;
    SubstituteUnresolvedOrdinalsSettings unresolved_ordinals;
    OptimizeUpdateFields::Binder update_fields_binder;
    ResolveHintsSettings hints;
    std::shared_ptr<HintErrorHandler> hint_error_handler;
    bool legacy_keep_command_output_schema = false;
    std::shared_ptr<const FunctionRegistry> internal_function_registry;
    SubqueryValidationSettings subquery_validation;
    CheckAnalysisSettings check_analysis;
    std::shared_ptr<const AnalyzerResolutionServices> resolution_services;
};
// Permanent source base, Hybrid entry and default batch order. Query-owned
// native read capabilities permit the proven domain; general missing batches
// reject assembly, and concrete checks remain mandatory.
class Analyzer : public RuleExecutor<LogicalPlan>, public CheckAnalysis, public SQLConfHelper {
public:
    explicit Analyzer(std::shared_ptr<CatalogManager> catalog_manager, AnalyzerSettings settings = {})
        : CheckAnalysis(settings.subquery_validation, settings.check_analysis), catalog_manager_(std::move(catalog_manager)), configuration_(std::move(settings)), resolve_random_seed_rule_(std::make_shared<ResolveRandomSeed>()) {}
    const std::shared_ptr<CatalogManager> &catalog_manager() const override {
        if (!catalog_manager_) throw UnsupportedAnalysisPath("CatalogManager binding unavailable");
        return catalog_manager_;
    }
    virtual std::vector<std::shared_ptr<const Rule<LogicalPlan>>> extended_resolution_rules() const { return {}; }
    virtual std::vector<std::shared_ptr<const Rule<LogicalPlan>>> hint_resolution_rules() const { return {}; }
    virtual std::vector<std::shared_ptr<const Rule<LogicalPlan>>> post_hoc_resolution_rules() const { return {}; }
    virtual std::vector<std::shared_ptr<const ResolverExtension>> single_pass_resolver_extensions() const { return {}; }
    virtual std::vector<std::shared_ptr<const ResolverExtension>> single_pass_metadata_resolver_extensions() const { return {}; }
    Ptr execute(const Ptr &plan) const override {
        return AnalysisContext::with_new_analysis_context([&] { return execute_same_context(plan); });
    }
    virtual Ptr execute_and_check(const Ptr &, QueryPlanningTracker &) const;
protected:
    std::vector<Batch> batches() const override;
    const std::shared_ptr<const ResolveRandomSeed> &resolve_random_seed_rule() const { return resolve_random_seed_rule_; }
    Batch substitution_batch() const;
    Batch disable_hints_batch() const;
    Batch hints_batch() const;
    Batch remove_unresolved_hints_batch() const;
    Batch keep_legacy_outputs_batch() const;
    Batch simple_sanity_check_batch() const;
    Batch nondeterministic_batch() const;
    Batch cleanup_batch() const;
    Batch resolution_batch() const;
    Batch remove_temp_resolved_column_batch() const;
    Batch post_hoc_resolution_batch() const;
    Batch scala_udf_null_handling_batch() const;
    Batch udf_batch() const;
    Batch dml_rewrite_batch() const;
    Batch subquery_batch() const;
    Batch handle_special_command_batch() const;
    Batch remove_watermark_for_batch_query_batch() const;
    std::vector<Batch> early_batches() const;
    std::string name() const override { return "org.apache.spark.sql.catalyst.analysis.Analyzer"; }
    RuleExecutorSettings settings() const override { return configuration_.rule_executor; }
    Strategy analyzer_fixed_point() const {
        return fixed_point(conf()->analyzer_max_iterations(), true, "spark.sql.analyzer.maxIterations");
    }
    std::optional<std::string> validate_plan_changes(const Ptr &, const Ptr &current) const override {
        return LogicalPlanIntegrity::validate_expr_id_uniqueness(current);
    }
private:
    class HandleSpecialCommand;
    Ptr execute_same_context(const Ptr &) const;
    const AnalyzerResolutionServices &resolution_services() const;
    std::vector<std::shared_ptr<const Rule<LogicalPlan>>> type_coercion_rules() const;
    const std::shared_ptr<CatalogManager> catalog_manager_;
    const AnalyzerSettings configuration_;
    const std::shared_ptr<const ResolveRandomSeed> resolve_random_seed_rule_;
};
} // namespace cspark::catalyst
