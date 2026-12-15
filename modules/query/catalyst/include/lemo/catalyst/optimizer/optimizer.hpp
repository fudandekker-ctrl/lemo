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
#include "lemo/catalyst/analysis/planning_native_error.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/rules/planning_rules_settings.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/catalyst/plans/logical/logical_plan_integrity.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/optimizer/collapse_project.hpp"
#include <variant>
#include <unordered_map>
namespace lemo::catalyst {
class CatalogManager;
class OptimizerServices;
class UnsupportedOptimizerPath : public std::runtime_error, public PlanningNativeError<UnsupportedOptimizerPath> {
public:
    explicit UnsupportedOptimizerPath(const std::string &feature) : std::runtime_error("Unsupported optimizer path: " + feature) {}
};
template<> struct NativeQualification<UnsupportedOptimizerPath> {
    static UnsupportedOptimizerPath prepare(UnsupportedOptimizerPath value) { return value; }
    // This exact error owns only standard native diagnostic strings/maps.
    static void validate(const UnsupportedOptimizerPath &) {}
};

enum class OptimizerReadPhase { Before, After };
struct OptimizerSettings {
    PlanningBorrow<const OptimizerServices> services;
    bool prevent_constant_folding_for_count_bug = true;
    CollapseProjectOptions subquery_collapse_project;
    PlanningRuleExecutorSettings rule_executor;
    ExprUtils::GroupingTypeCheck grouping_type_check;
    PlanningClosure<void(PlanChangeLogLevel, const std::string &)> log_sink;
    // Native adapter capability proof, independent of optional plan validation.
    // Its presence enables only the first exact read domain, never a caller
    // replacement rule sequence. Missing proof retains general-path refusal.
    PlanningClosure<void(const LogicalPlan::Ptr &, OptimizerReadPhase)> validate_read_plan;
};
class OptimizerSettingsStored {
    friend class Optimizer;
    friend struct FieldCodec<OptimizerSettings>;
    friend struct FieldRead<OptimizerSettingsStored>;
    using S0 = typename FieldCodec<decltype(OptimizerSettings::services)>::Stored;
    using S1 = typename FieldCodec<decltype(OptimizerSettings::prevent_constant_folding_for_count_bug)>::Stored;
    using S2 = typename FieldCodec<decltype(OptimizerSettings::subquery_collapse_project)>::Stored;
    using S3 = typename FieldCodec<decltype(OptimizerSettings::rule_executor)>::Stored;
    using S4 = typename FieldCodec<decltype(OptimizerSettings::grouping_type_check)>::Stored;
    using S5 = typename FieldCodec<decltype(OptimizerSettings::log_sink)>::Stored;
    using S6 = typename FieldCodec<decltype(OptimizerSettings::validate_read_plan)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3, S4, S5, S6>;
    explicit OptimizerSettingsStored(std::tuple<S0, S1, S2, S3, S4, S5, S6> &&values) noexcept : fields_(std::move(values)) {}
public:
    OptimizerSettingsStored(OptimizerSettingsStored &&) noexcept = default;
    OptimizerSettingsStored(const OptimizerSettingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<OptimizerSettingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const OptimizerSettingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const OptimizerSettingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<OptimizerSettings> {
    using Stored = OptimizerSettingsStored;
    static Stored store(PlanningOwnerAccess &access, OptimizerSettings value) {
        return Stored({FieldCodec<decltype(OptimizerSettings::services)>::store(access, std::move(value.services)),
            FieldCodec<decltype(OptimizerSettings::prevent_constant_folding_for_count_bug)>::store(access, std::move(value.prevent_constant_folding_for_count_bug)),
            FieldCodec<decltype(OptimizerSettings::subquery_collapse_project)>::store(access, std::move(value.subquery_collapse_project)),
            FieldCodec<decltype(OptimizerSettings::rule_executor)>::store(access, std::move(value.rule_executor)),
            FieldCodec<decltype(OptimizerSettings::grouping_type_check)>::store(access, std::move(value.grouping_type_check)),
            FieldCodec<decltype(OptimizerSettings::log_sink)>::store(access, std::move(value.log_sink)),
            FieldCodec<decltype(OptimizerSettings::validate_read_plan)>::store(access, std::move(value.validate_read_plan))});
    }
};
template<> struct FieldRead<OptimizerSettingsStored> {
    using Local = OptimizerSettings;
    static Local read(PlanningOwnerAccess &access, const OptimizerSettingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(OptimizerSettings::services)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(OptimizerSettings::prevent_constant_folding_for_count_bug)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(OptimizerSettings::subquery_collapse_project)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(OptimizerSettings::rule_executor)>::Stored>::read(access, value.fields_.get<3>()),
            FieldRead<typename FieldCodec<decltype(OptimizerSettings::grouping_type_check)>::Stored>::read(access, value.fields_.get<4>()),
            FieldRead<typename FieldCodec<decltype(OptimizerSettings::log_sink)>::Stored>::read(access, value.fields_.get<5>()),
            FieldRead<typename FieldCodec<decltype(OptimizerSettings::validate_read_plan)>::Stored>::read(access, value.fields_.get<6>())};
    }
};

// Optimizer.scala:49-517. The permanent framework, separate from coverage of
// default batches and their concrete rules. No reduced default optimizer.
class Optimizer : public RuleExecutor<LogicalPlan>, public SQLConfHelper {
protected:
    struct BaseGCArgs { std::tuple<cppgc::Member<const CatalogManager>, OptimizerSettingsStored> fields; };
    static BaseGCArgs prepare_base(PlanningOwnerAccess &, PlanningBorrow<const CatalogManager>, OptimizerSettings = {});
public:
    Optimizer(PlanningOwnerAccess &access, BaseGCArgs &&args) noexcept
        : RuleExecutor<LogicalPlan>(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { RuleExecutor<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    virtual ~Optimizer() = 0;
    Ptr execute(const Ptr &) const override;
    using RuleList = std::vector<PlanningBorrow<const Rule<LogicalPlan>>>;
    using NestedBatch = std::variant<Batch, std::vector<Batch>>;
    static std::vector<Batch> flatten_batches(const std::vector<NestedBatch> &);
    virtual std::vector<Batch> default_batches() const;
    virtual std::vector<std::string> non_excludable_rules() const;
    virtual RuleList extended_operator_optimization_rules() const { return {}; }
    virtual RuleList early_scan_push_down_rules() const { return {}; }
    virtual RuleList pre_cbo_rules() const { return {}; }
    class FinishAnalysis;
    // Borrows its owning query Optimizer, matching the source inner object.
    class OptimizeSubqueries final : public Rule<LogicalPlan> {
        struct GCArgs { std::string name; std::tuple<cppgc::Member<const Optimizer>> fields; };
        friend struct NodeFactory<OptimizeSubqueries>;
        static GCArgs prepare(PlanningOwnerAccess &, const Optimizer &);
    public:
        OptimizeSubqueries(PlanningOwnerAccess &access, GCArgs &&args) noexcept
            : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
        void Trace(cppgc::Visitor *) const override;
        Ptr apply(const Ptr &) const override;
    private:
        static Ptr remove_top_level_sort(const Ptr &);
        Ptr optimize_subquery(const SubqueryExpression<LogicalPlan> &, const LogicalPlan::Children &) const;
        PlanningBorrow<const Optimizer> owner() const;
        PlanningFields<cppgc::Member<const Optimizer>> fields_;
    };
    class UpdateCTERelationStats final : public Rule<LogicalPlan> {
        struct GCArgs { std::string name; std::tuple<StatisticsOptionsStored> fields; };
        friend struct NodeFactory<UpdateCTERelationStats>;
        static GCArgs prepare(PlanningOwnerAccess &access, StatisticsOptions options = {}) {
            return {"org.apache.spark.sql.catalyst.optimizer.Optimizer$UpdateCTERelationStats", {FieldCodec<StatisticsOptions>::store(access, std::move(options))}};
        }
    public:
        UpdateCTERelationStats(PlanningOwnerAccess &access, GCArgs &&args) noexcept
            : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
        void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
        Ptr apply(const Ptr &) const override;
    private:
        using StatsMap = std::unordered_map<int64_t, Statistics>;
        Ptr update_cte_stats(const Ptr &, StatsMap &) const;
        StatisticsOptions options() const { auto access = CurrentAccess::get(); return FieldRead<StatisticsOptionsStored>::read(access, fields_.get<0>()); }
        PlanningFields<StatisticsOptionsStored> fields_;
    };
protected:
    // Named assembly helpers, not additional extension hooks or executable placeholders.
    Batch finish_analysis_batch() const;
    Batch rewrite_with_expression_batch() const;
    Batch eliminate_distinct_batch() const;
    Batch inline_cte_batch() const;
    Batch union_batch() const;
    Batch local_relation_early_batch() const;
    Batch pullup_correlated_expressions_batch() const;
    Batch subquery_batch() const;
    Batch replace_operators_batch() const;
    Batch aggregate_batch() const;
    Batch infer_filters_batch() const;
    Batch push_extra_predicate_through_join_batch() const;
    Batch clean_up_temporary_cte_info_batch() const;
    Batch update_cte_relation_stats_batch() const;
    Batch join_reorder_batch() const;
    Batch eliminate_sorts_batch() const;
    Batch decimal_optimizations_batch() const;
    Batch distinct_aggregate_rewrite_batch() const;
    Batch object_expressions_optimization_batch() const;
    Batch local_relation_batch() const;
    Batch optimize_one_row_plan_batch() const;
    Batch check_cartesian_products_batch() const;
    Batch rewrite_subquery_batch() const;
    Batch normalize_floating_numbers_batch() const;
    Batch replace_update_fields_expression_batch() const;
    RuleList operator_optimization_rule_set() const;
    std::vector<Batch> operator_optimization_batches() const;
    PlanningBorrow<const OptimizerServices> service_context() const {
        auto access = CurrentAccess::get();
        auto services = access.local(fields_.get<1>().fields_.get<0>());
        if (!services) throw UnsupportedOptimizerPath("default batches require query-owned OptimizerServices");
        return services;
    }
    bool has_read_profile() const { return bool(read_plan_validator()); }
    // Construction-time native adaptation of the same excludedRules contract.
    // Only explicitly excluded, non-protected rules may avoid construction.
    std::set<std::string> excluded_rules_for_assembly() const;
    bool prevent_constant_folding_for_count_bug() const {
        auto access = CurrentAccess::get();
        return FieldRead<OptimizerSettingsStored::S1>::read(access, fields_.get<1>().fields_.get<1>());
    }
    std::vector<Batch> batches() const final;
    std::string name() const override { return "org.apache.spark.sql.catalyst.optimizer.Optimizer"; }
    RuleExecutorSettings settings() const override { auto access = CurrentAccess::get(); return PlanningRuleExecutorSettings::read(access, fields_.get<1>().fields_.get<3>()); }
    Strategy optimizer_fixed_point() const {
        return fixed_point(conf()->optimizer_max_iterations(), false, "spark.sql.optimizer.maxIterations");
    }
    PlanningBorrow<const CatalogManager> catalog_manager() const {
        auto access = CurrentAccess::get();
        auto catalog = access.local(fields_.get<0>());
        if (!catalog) throw UnsupportedOptimizerPath("CatalogManager unavailable");
        return catalog;
    }
    std::set<std::string> excluded_once_batches() const override;
    std::optional<std::string> validate_plan_changes(const Ptr &, const Ptr &) const override;
    std::optional<std::string> validate_plan_changes_lightweight(const Ptr &, const Ptr &) const override;
private:
    decltype(OptimizerSettings::validate_read_plan) read_plan_validator() const {
        auto access = CurrentAccess::get();
        return FieldRead<OptimizerSettingsStored::S6>::read(access, fields_.get<1>().fields_.get<6>());
    }
    ExprUtils::GroupingTypeCheck grouping_type_check() const {
        auto access = CurrentAccess::get();
        return FieldRead<OptimizerSettingsStored::S4>::read(access, fields_.get<1>().fields_.get<4>());
    }
    decltype(OptimizerSettings::log_sink) log_sink() const {
        auto access = CurrentAccess::get();
        return FieldRead<OptimizerSettingsStored::S5>::read(access, fields_.get<1>().fields_.get<5>());
    }
    CollapseProjectOptions subquery_collapse_project() const {
        auto access = CurrentAccess::get();
        return FieldRead<OptimizerSettingsStored::S2>::read(access, fields_.get<1>().fields_.get<2>());
    }
    PlanningFields<cppgc::Member<const CatalogManager>, OptimizerSettingsStored> fields_;
};
// Optimizer.scala:582-587. The companion instance is query-owner scoped in
// C++; inject the native catalog/services instead of constructing JVM test
// catalogs and empty Scala registries. Inherit the complete standard batches.
class SimpleTestOptimizer : public Optimizer {
    struct GCArgs { BaseGCArgs base; };
    friend struct NodeFactory<SimpleTestOptimizer>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const CatalogManager> catalog,
            OptimizerSettings settings = {}) {
        return {prepare_base(access, catalog, std::move(settings))};
    }
protected:
    SimpleTestOptimizer(PlanningOwnerAccess &access, BaseGCArgs &&args) noexcept
        : Optimizer(access, std::move(args)) {}
public:
    SimpleTestOptimizer(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SimpleTestOptimizer(access, std::move(args.base)) {}
};
} // namespace lemo::catalyst
