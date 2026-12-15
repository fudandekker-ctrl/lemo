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
#include "lemo/catalyst/analysis/resolve_random_seed.hpp"
#include "lemo/catalyst/rules/planning_rules_settings.hpp"
#include "lemo/catalyst/analysis/analyzer_resolution_services.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/resolve_hints.hpp"
#include "lemo/catalyst/analysis/substitute_unresolved_ordinals.hpp"
#include "lemo/catalyst/optimizer/update_fields.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/plans/logical/logical_plan_integrity.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/analysis/resolver/hybrid_analyzer.hpp"
namespace lemo::catalyst {
class CatalogManager;
class AnalyzerResolutionServices;
class ResolverExtension;
struct AnalyzerSettings {
    PlanningRuleExecutorSettings rule_executor;
    HybridAnalyzerSettings hybrid_analyzer;
    ResolverGuardSettings resolver_guard;
    ResolverSettings single_pass_resolver;
    SubstituteUnresolvedOrdinalsSettings unresolved_ordinals;
    OptimizeUpdateFields::Binder update_fields_binder;
    ResolveHintsSettings hints;
    PlanningBorrow<const HintErrorHandler> hint_error_handler;
    PlanningBorrow<const FunctionRegistry> internal_function_registry;
    SubqueryValidationSettings subquery_validation;
    CheckAnalysisSettings check_analysis;
    PlanningBorrow<const AnalyzerResolutionServices> resolution_services;
};
class AnalyzerSettingsStored {
    friend class Analyzer;
    friend struct FieldCodec<AnalyzerSettings>;
    friend struct FieldRead<AnalyzerSettingsStored>;
    using S0 = typename FieldCodec<decltype(AnalyzerSettings::rule_executor)>::Stored;
    using S1 = typename FieldCodec<decltype(AnalyzerSettings::hybrid_analyzer)>::Stored;
    using S2 = typename FieldCodec<decltype(AnalyzerSettings::resolver_guard)>::Stored;
    using S3 = typename FieldCodec<decltype(AnalyzerSettings::single_pass_resolver)>::Stored;
    using S4 = typename FieldCodec<decltype(AnalyzerSettings::unresolved_ordinals)>::Stored;
    using S5 = typename FieldCodec<decltype(AnalyzerSettings::update_fields_binder)>::Stored;
    using S6 = typename FieldCodec<decltype(AnalyzerSettings::hints)>::Stored;
    using S7 = typename FieldCodec<decltype(AnalyzerSettings::hint_error_handler)>::Stored;
    using S8 = typename FieldCodec<decltype(AnalyzerSettings::internal_function_registry)>::Stored;
    using S9 = typename FieldCodec<decltype(AnalyzerSettings::subquery_validation)>::Stored;
    using S10 = typename FieldCodec<decltype(AnalyzerSettings::check_analysis)>::Stored;
    using S11 = typename FieldCodec<decltype(AnalyzerSettings::resolution_services)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3, S4, S5, S6, S7, S8, S9, S10, S11>;
    explicit AnalyzerSettingsStored(std::tuple<S0, S1, S2, S3, S4, S5, S6, S7, S8, S9, S10, S11> &&values) noexcept : fields_(std::move(values)) {}
public:
    AnalyzerSettingsStored(AnalyzerSettingsStored &&) noexcept = default;
    AnalyzerSettingsStored(const AnalyzerSettingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<AnalyzerSettingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const AnalyzerSettingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const AnalyzerSettingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<AnalyzerSettings> {
    using Stored = AnalyzerSettingsStored;
    static Stored store(PlanningOwnerAccess &access, AnalyzerSettings value) {
        return Stored({FieldCodec<decltype(AnalyzerSettings::rule_executor)>::store(access, std::move(value.rule_executor)),
            FieldCodec<decltype(AnalyzerSettings::hybrid_analyzer)>::store(access, std::move(value.hybrid_analyzer)),
            FieldCodec<decltype(AnalyzerSettings::resolver_guard)>::store(access, std::move(value.resolver_guard)),
            FieldCodec<decltype(AnalyzerSettings::single_pass_resolver)>::store(access, std::move(value.single_pass_resolver)),
            FieldCodec<decltype(AnalyzerSettings::unresolved_ordinals)>::store(access, std::move(value.unresolved_ordinals)),
            FieldCodec<decltype(AnalyzerSettings::update_fields_binder)>::store(access, std::move(value.update_fields_binder)),
            FieldCodec<decltype(AnalyzerSettings::hints)>::store(access, std::move(value.hints)),
            FieldCodec<decltype(AnalyzerSettings::hint_error_handler)>::store(access, std::move(value.hint_error_handler)),
            FieldCodec<decltype(AnalyzerSettings::internal_function_registry)>::store(access, std::move(value.internal_function_registry)),
            FieldCodec<decltype(AnalyzerSettings::subquery_validation)>::store(access, std::move(value.subquery_validation)),
            FieldCodec<decltype(AnalyzerSettings::check_analysis)>::store(access, std::move(value.check_analysis)),
            FieldCodec<decltype(AnalyzerSettings::resolution_services)>::store(access, std::move(value.resolution_services))});
    }
};
template<> struct FieldRead<AnalyzerSettingsStored> {
    using Local = AnalyzerSettings;
    static Local read(PlanningOwnerAccess &access, const AnalyzerSettingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(AnalyzerSettings::rule_executor)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(AnalyzerSettings::hybrid_analyzer)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(AnalyzerSettings::resolver_guard)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(AnalyzerSettings::single_pass_resolver)>::Stored>::read(access, value.fields_.get<3>()),
            FieldRead<typename FieldCodec<decltype(AnalyzerSettings::unresolved_ordinals)>::Stored>::read(access, value.fields_.get<4>()),
            FieldRead<typename FieldCodec<decltype(AnalyzerSettings::update_fields_binder)>::Stored>::read(access, value.fields_.get<5>()),
            FieldRead<typename FieldCodec<decltype(AnalyzerSettings::hints)>::Stored>::read(access, value.fields_.get<6>()),
            FieldRead<typename FieldCodec<decltype(AnalyzerSettings::hint_error_handler)>::Stored>::read(access, value.fields_.get<7>()),
            FieldRead<typename FieldCodec<decltype(AnalyzerSettings::internal_function_registry)>::Stored>::read(access, value.fields_.get<8>()),
            FieldRead<typename FieldCodec<decltype(AnalyzerSettings::subquery_validation)>::Stored>::read(access, value.fields_.get<9>()),
            FieldRead<typename FieldCodec<decltype(AnalyzerSettings::check_analysis)>::Stored>::read(access, value.fields_.get<10>()),
            FieldRead<typename FieldCodec<decltype(AnalyzerSettings::resolution_services)>::Stored>::read(access, value.fields_.get<11>())};
    }
};

// Permanent source base, Hybrid entry and default batch order. Query-owned
// native read capabilities permit the proven domain; general missing batches
// reject assembly, and concrete checks remain mandatory.
class Analyzer : public RuleExecutor<LogicalPlan>, public CheckAnalysis, public SQLConfHelper {
protected:
    using PlanFields = PlanningFields<cppgc::Member<const CatalogManager>, AnalyzerSettingsStored, cppgc::Member<const ResolveRandomSeed>>;
    struct BaseGCArgs {
        CheckAnalysis::GCBase checks;
        std::tuple<cppgc::Member<const CatalogManager>, AnalyzerSettingsStored, cppgc::Member<const ResolveRandomSeed>> fields;
    };
    static BaseGCArgs prepare_base(PlanningOwnerAccess &, PlanningBorrow<const CatalogManager>, AnalyzerSettings = {});
public:
    static void retain_resolution_configs_for_analysis(const sql::internal::SQLConf::Ptr &,
        const sql::internal::SQLConf::Ptr &);
    Analyzer(PlanningOwnerAccess &access, BaseGCArgs &&args) noexcept
        : RuleExecutor<LogicalPlan>(access), CheckAnalysis(access, std::move(args.checks)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override {
        RuleExecutor<LogicalPlan>::Trace(visitor); CheckAnalysis::Trace(visitor); fields_.Trace(visitor);
    }
    PlanningBorrow<const CatalogManager> catalog_manager() const override {
        auto access = CurrentAccess::get();
        auto catalog = access.local(fields_.get<0>());
        if (!catalog) throw UnsupportedAnalysisPath("CatalogManager binding unavailable");
        return catalog;
    }
    virtual std::vector<PlanningBorrow<const Rule<LogicalPlan>>> extended_resolution_rules() const { return {}; }
    virtual std::vector<PlanningBorrow<const Rule<LogicalPlan>>> hint_resolution_rules() const { return {}; }
    virtual std::vector<PlanningBorrow<const Rule<LogicalPlan>>> post_hoc_resolution_rules() const { return {}; }
    virtual std::vector<PlanningBorrow<const ResolverExtension>> single_pass_resolver_extensions() const { return {}; }
    virtual std::vector<PlanningBorrow<const ResolverExtension>> single_pass_metadata_resolver_extensions() const { return {}; }
    Ptr execute(const Ptr &plan) const override {
        return AnalysisContext::with_new_analysis_context([&] { return execute_same_context(plan); });
    }
    virtual Ptr execute_and_check(const Ptr &, const QueryPlanningTracker &) const;
protected:
    std::vector<Batch> batches() const override;
    PlanningBorrow<const ResolveRandomSeed> resolve_random_seed_rule() const { auto access = CurrentAccess::get(); return access.local(fields_.get<2>()); }
    Batch substitution_batch() const;
    Batch disable_hints_batch() const;
    Batch hints_batch() const;
    Batch remove_unresolved_hints_batch() const;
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
    RuleExecutorSettings settings() const override { auto access = CurrentAccess::get(); return PlanningRuleExecutorSettings::read(access, fields_.get<1>().fields_.get<0>()); }
    Strategy analyzer_fixed_point() const {
        return fixed_point(conf()->analyzer_max_iterations(), true, "spark.sql.analyzer.maxIterations");
    }
    std::optional<std::string> validate_plan_changes(const Ptr &, const Ptr &current) const override {
        return LogicalPlanIntegrity::validate_expr_id_uniqueness(current);
    }
private:
    class HandleSpecialCommand;
    class ResolveIdentifierClause;
    Ptr execute_same_context(const Ptr &) const;
    // Validates the native capability gate at each original preparation/execute boundary.
    PlanningBorrow<const AnalyzerResolutionServices> resolution_services() const;
    // Pure current-frame access; no complete Settings or service Arguments expansion.
    PlanningBorrow<const AnalyzerResolutionServices> resolution_service_context() const {
        auto access = CurrentAccess::get();
        return access.local(fields_.get<1>().fields_.get<11>());
    }
    std::vector<PlanningBorrow<const Rule<LogicalPlan>>> type_coercion_rules() const;
    using GCArgs = BaseGCArgs;
    friend struct NodeFactory<Analyzer>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const CatalogManager> catalog, AnalyzerSettings settings = {}) {
        return prepare_base(access, std::move(catalog), std::move(settings));
    }
    decltype(AnalyzerSettings::hint_error_handler) hint_error_handler_settings() const {
        auto access = CurrentAccess::get();
        using Stored = typename FieldCodec<decltype(AnalyzerSettings::hint_error_handler)>::Stored;
        return FieldRead<Stored>::read(access, fields_.get<1>().fields_.get<7>());
    }
    decltype(AnalyzerSettings::hints) hints_settings() const {
        auto access = CurrentAccess::get();
        using Stored = typename FieldCodec<decltype(AnalyzerSettings::hints)>::Stored;
        return FieldRead<Stored>::read(access, fields_.get<1>().fields_.get<6>());
    }
    decltype(AnalyzerSettings::hybrid_analyzer) hybrid_analyzer_settings() const {
        auto access = CurrentAccess::get();
        using Stored = typename FieldCodec<decltype(AnalyzerSettings::hybrid_analyzer)>::Stored;
        return FieldRead<Stored>::read(access, fields_.get<1>().fields_.get<1>());
    }
    decltype(AnalyzerSettings::internal_function_registry) internal_function_registry_settings() const {
        auto access = CurrentAccess::get();
        using Stored = typename FieldCodec<decltype(AnalyzerSettings::internal_function_registry)>::Stored;
        return FieldRead<Stored>::read(access, fields_.get<1>().fields_.get<8>());
    }
    decltype(AnalyzerSettings::resolver_guard) resolver_guard_settings() const {
        auto access = CurrentAccess::get();
        using Stored = typename FieldCodec<decltype(AnalyzerSettings::resolver_guard)>::Stored;
        return FieldRead<Stored>::read(access, fields_.get<1>().fields_.get<2>());
    }
    decltype(AnalyzerSettings::rule_executor) rule_executor_settings() const {
        auto access = CurrentAccess::get();
        using Stored = typename FieldCodec<decltype(AnalyzerSettings::rule_executor)>::Stored;
        return FieldRead<Stored>::read(access, fields_.get<1>().fields_.get<0>());
    }
    decltype(AnalyzerSettings::single_pass_resolver) single_pass_resolver_settings() const {
        auto access = CurrentAccess::get();
        using Stored = typename FieldCodec<decltype(AnalyzerSettings::single_pass_resolver)>::Stored;
        return FieldRead<Stored>::read(access, fields_.get<1>().fields_.get<3>());
    }
    decltype(AnalyzerSettings::unresolved_ordinals) unresolved_ordinals_settings() const {
        auto access = CurrentAccess::get();
        using Stored = typename FieldCodec<decltype(AnalyzerSettings::unresolved_ordinals)>::Stored;
        return FieldRead<Stored>::read(access, fields_.get<1>().fields_.get<4>());
    }
    decltype(AnalyzerSettings::update_fields_binder) update_fields_binder_settings() const {
        auto access = CurrentAccess::get();
        using Stored = typename FieldCodec<decltype(AnalyzerSettings::update_fields_binder)>::Stored;
        return FieldRead<Stored>::read(access, fields_.get<1>().fields_.get<5>());
    }
    PlanFields fields_;
};
} // namespace lemo::catalyst
