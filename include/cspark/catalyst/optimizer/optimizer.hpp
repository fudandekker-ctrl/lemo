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
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/plans/logical/logical_plan_integrity.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include "cspark/catalyst/optimizer/collapse_project.hpp"
#include <variant>
#include <unordered_map>
namespace cspark::catalyst {
class CatalogManager;
struct OptimizerServices;
class UnsupportedOptimizerPath : public std::runtime_error {
public:
    explicit UnsupportedOptimizerPath(const std::string &feature) : std::runtime_error("Unsupported optimizer path: " + feature) {}
};
enum class OptimizerReadPhase { Before, After };
struct OptimizerSettings {
    std::shared_ptr<const OptimizerServices> services;
    bool prevent_constant_folding_for_count_bug = true;
    CollapseProjectOptions subquery_collapse_project;
    RuleExecutorSettings rule_executor;
    ExprUtils::GroupingTypeCheck grouping_type_check;
    std::function<void(PlanChangeLogLevel, const std::string &)> log_sink;
    // Native adapter capability proof, independent of optional plan validation.
    // Its presence enables only the first exact read domain, never a caller
    // replacement rule sequence. Missing proof retains general-path refusal.
    std::function<void(const LogicalPlan::Ptr &, OptimizerReadPhase)> validate_read_plan;
};
// Optimizer.scala:49-517. The permanent framework, separate from coverage of
// default batches and their concrete rules. No reduced default optimizer.
class Optimizer : public RuleExecutor<LogicalPlan>, public SQLConfHelper {
public:
    explicit Optimizer(std::shared_ptr<CatalogManager> catalog, OptimizerSettings configuration = {})
        : catalog_manager_(std::move(catalog)), configuration_(std::move(configuration)) {}
    virtual ~Optimizer() = 0;
    Ptr execute(const Ptr &) const override;
    using RuleList = std::vector<std::shared_ptr<const Rule<LogicalPlan>>>;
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
    public:
        explicit OptimizeSubqueries(const Optimizer &owner)
            : Rule("org.apache.spark.sql.catalyst.optimizer.Optimizer$OptimizeSubqueries"), owner_(owner) {}
        Ptr apply(const Ptr &) const override;
    private:
        static Ptr remove_top_level_sort(const Ptr &);
        Ptr optimize_subquery(const SubqueryExpression<LogicalPlan> &) const;
        const Optimizer &owner_;
    };
    class UpdateCTERelationStats final : public Rule<LogicalPlan> {
    public:
        explicit UpdateCTERelationStats(StatisticsOptions options = {})
            : Rule("org.apache.spark.sql.catalyst.optimizer.Optimizer$UpdateCTERelationStats"), options_(std::move(options)) {}
        Ptr apply(const Ptr &) const override;
    private:
        using StatsMap = std::unordered_map<int64_t, Statistics>;
        Ptr update_cte_stats(const Ptr &, StatsMap &) const;
        const StatisticsOptions options_;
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
    const OptimizerServices &services() const;
    bool has_read_profile() const { return bool(configuration_.validate_read_plan); }
    // Construction-time native adaptation of the same excludedRules contract.
    // Only explicitly excluded, non-protected rules may avoid construction.
    std::set<std::string> excluded_rules_for_assembly() const;
    bool prevent_constant_folding_for_count_bug() const { return configuration_.prevent_constant_folding_for_count_bug; }
    std::vector<Batch> batches() const final;
    std::string name() const override { return "org.apache.spark.sql.catalyst.optimizer.Optimizer"; }
    RuleExecutorSettings settings() const override { return configuration_.rule_executor; }
    Strategy optimizer_fixed_point() const {
        return fixed_point(conf()->optimizer_max_iterations(), false, "spark.sql.optimizer.maxIterations");
    }
    const std::shared_ptr<CatalogManager> &catalog_manager() const {
        if (!catalog_manager_) throw UnsupportedOptimizerPath("CatalogManager unavailable");
        return catalog_manager_;
    }
    std::set<std::string> excluded_once_batches() const override;
    std::optional<std::string> validate_plan_changes(const Ptr &, const Ptr &) const override;
    std::optional<std::string> validate_plan_changes_lightweight(const Ptr &, const Ptr &) const override;
private:
    const std::shared_ptr<CatalogManager> catalog_manager_;
    const OptimizerSettings configuration_;
};
} // namespace cspark::catalyst
