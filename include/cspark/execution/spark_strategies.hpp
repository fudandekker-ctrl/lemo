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
#include "cspark/execution/spark_plan.hpp"
#include "cspark/execution/aggregate/agg_utils.hpp"
#include "cspark/catalyst/planning/query_planner.hpp"
#include "cspark/catalyst/optimizer/join_selection_helper.hpp"
#include "cspark/execution/joins/broadcast_hash_join_exec.hpp"
#include <limits>
#include <optional>
namespace cspark::execution {
class PlanLater final : public LeafExecNode {
public:
    explicit PlanLater(catalyst::LogicalPlan::Ptr plan);
    const catalyst::LogicalPlan::Ptr &plan() const { return plan_; }
    Attributes output() const override { return plan_->output(); }
    std::string node_name() const override { return "PlanLater"; }
    std::string arg_string(size_t fields = 25) const override { return plan_->simple_string(fields); }
    std::string code_arguments() const override { return plan_->as_code(); }
    JsonFields json_fields() const override { return {{"plan", plan_->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override { return plan_->hash_code(); }
    BatchRDDPtr do_execute() const override;
private:
    const catalyst::LogicalPlan::Ptr plan_; // source Product field, not a physical tree child
};
class SparkStrategy : public catalyst::GenericStrategy<SparkPlan> {
protected:
    PhysicalPtr plan_later(const catalyst::LogicalPlan::Ptr &) const override;
};
// SparkStrategies.Aggregation's batch relational branch. Key normalization is
// explicit: source UnsafeRow normalization must not become a DuckDB value kernel.
// A provider must qualify its backend's equality/hash semantics for these keys.
class Aggregation final : public SparkStrategy {
public:
    using NormalizeKey = std::function<catalyst::Expression::Ptr(const catalyst::Expression::Ptr &)>;
    Aggregation(aggregate::AggUtils::NodeFactory, NormalizeKey);
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
private:
    const std::optional<aggregate::AggUtils> aggregates_;
    const NormalizeKey normalize_key_;
};
// Fixed SparkStrategies.JoinSelection. Session SQLConf is an immutable query
// snapshot; native equality/hash and ordering eligibility are backend contracts.
struct JoinSelectionConfig {
    catalyst::JoinSelectionOptions join_selection;
    joins::BroadcastHashJoinOptions broadcast_hash_join;
    bool require_all_cluster_keys = false;
};
class JoinSelection final : public SparkStrategy, private catalyst::JoinSelectionHelper {
public:
    using OrderableKeys = std::function<bool(const catalyst::Expression::Children &)>;
    JoinSelection(JoinSelectionConfig, catalyst::ExtractEquiJoinKeys::DefaultLiteralFactory,
        HashKeySupport, OrderableKeys, std::shared_ptr<catalyst::HintErrorHandler>);
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
private:
    void check_hint_build_side(bool hint_only, const std::optional<catalyst::BuildSide> &,
        const catalyst::JoinType::Ptr &, const catalyst::JoinHint &, bool broadcast) const;
    void check_hint_non_equi_join(const catalyst::JoinHint &) const;
    const JoinSelectionConfig config_;
    const catalyst::ExtractEquiJoinKeys::DefaultLiteralFactory default_literal_;
    const HashKeySupport hash_key_support_;
    const OrderableKeys orderable_keys_;
    const std::shared_ptr<catalyst::HintErrorHandler> hint_error_handler_;
};
// SparkStrategies.scala:85-137. Source relative order is before BasicOperators.
class SpecialLimits final : public SparkStrategy {
public:
    explicit SpecialLimits(int32_t top_k_sort_fallback_threshold = std::numeric_limits<int32_t>::max() - 15)
        : top_k_sort_fallback_threshold_(top_k_sort_fallback_threshold) {}
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
private:
    std::optional<PhysicalPtr> plan_take_ordered(const catalyst::LogicalPlan::Ptr &) const;
    const int32_t top_k_sort_fallback_threshold_;
};
// SparkStrategies.scala:665-691. Ordinary SQL windows and two-phase rank limits.
class Window final : public SparkStrategy {
public:
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
};
class WindowGroupLimit final : public SparkStrategy {
public:
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
};
// BasicOperators' currently migrated relational cases. Remaining source cases
// are not silently converted to one native whole-query operator.
// Remaining BasicOperators cases are not converted into one whole-query task.
class BasicOperators final : public SparkStrategy {
public:
    explicit BasicOperators(std::optional<int32_t> leaf_node_default_parallelism = {})
        : leaf_node_default_parallelism_(leaf_node_default_parallelism) {}
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
private:
    const std::optional<int32_t> leaf_node_default_parallelism_;
};
// SparkStrategies.scala: common plan tagging path. The source's individual
// strategy objects not defined above and the default ordering remain unported,
// not stubbed.
class SparkStrategies : public catalyst::QueryPlanner<SparkPlan> {
public:
    Plans plan(const catalyst::LogicalPlan::Ptr &) const override;
};
} // namespace cspark::execution
