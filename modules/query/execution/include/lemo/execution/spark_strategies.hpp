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
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/aggregate/agg_utils.hpp"
#include "lemo/catalyst/planning/query_planner.hpp"
#include "lemo/catalyst/optimizer/join_selection_helper.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include <limits>
#include "lemo/execution/spark_planner_backend.hpp"
#include <optional>
namespace lemo::execution {
class PlanLater final : public LeafExecNode {
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const catalyst::LogicalPlan>> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<PlanLater>;
    static Prepared prepare(PlanningOwnerAccess &, catalyst::LogicalPlan::Ptr);
public:
    PlanLater(PlanningOwnerAccess &, GCArgs &&) noexcept;
    catalyst::LogicalPlan::Ptr plan() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *v) const override { LeafExecNode::Trace(v); fields_.Trace(v); }
    Attributes output() const override { return plan()->output(); }
    std::string node_name() const override { return "PlanLater"; }
    std::string arg_string(int32_t fields = 25) const override { return plan()->simple_string(fields); }
    std::string code_arguments() const override { return plan()->as_code(); }
    JsonFields json_fields() const override { return {{"plan", plan()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override { return plan()->hash_code(); }
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<cppgc::Member<const catalyst::LogicalPlan>> fields_; // non-child source Product field
};
class SparkStrategy : public catalyst::GenericStrategy<SparkPlan> {
protected:
    explicit SparkStrategy(PlanningOwnerAccess &access) noexcept : GenericStrategy(access) {}
    PhysicalPtr plan_later(const catalyst::LogicalPlan::Ptr &) const override;
};
class NativeFunctionEvals final : public SparkStrategy {
    struct GCArgs {};
    friend struct catalyst::NodeFactory<NativeFunctionEvals>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    NativeFunctionEvals(PlanningOwnerAccess &access, GCArgs &&) noexcept : SparkStrategy(access) {}
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
};
// SparkStrategies.Aggregation's batch relational branch. Key normalization is
// explicit: source UnsafeRow normalization must not become a DuckDB value kernel.
// A provider must qualify its backend's equality/hash semantics for these keys.
class Aggregation final : public SparkStrategy {
    struct GCArgs { std::tuple<cppgc::Member<const SparkPlannerBackend>, bool> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<Aggregation>;
    static Prepared prepare(PlanningOwnerAccess &access, SparkPlannerBackend::Ptr backend, bool state_aggregates = true) {
        return {{{access.member(backend), state_aggregates}}};
    }
public:
    Aggregation(PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkStrategy(access), fields_(std::move(args.fields)) {}
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
    void Trace(cppgc::Visitor *v) const override { SparkStrategy::Trace(v); fields_.Trace(v); }
private:
    SparkPlannerBackend::Ptr backend() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    catalyst::PlanningFields<cppgc::Member<const SparkPlannerBackend>, bool> fields_;
};
// Fixed SparkStrategies.JoinSelection. Session SQLConf is an immutable query
// snapshot; native equality/hash and ordering eligibility are backend contracts.
enum class RequestedJoinStrategy { Auto, Shuffle, BroadcastRight };
struct JoinSelectionConfig {
    catalyst::JoinSelectionOptions join_selection;
    joins::BroadcastHashJoinOptions broadcast_hash_join;
    bool require_all_cluster_keys = false;
    RequestedJoinStrategy requested_strategy = RequestedJoinStrategy::Auto;
    // Generic Spark selection has no row guard. Native planning supplies
    // a cap, even when the operator chose the full uint64_t range.
    std::optional<uint64_t> non_equi_broadcast_max_rows;
    using Stored = std::tuple<typename catalyst::FieldCodec<catalyst::JoinSelectionOptions>::Stored, int32_t, bool, int32_t, std::optional<uint64_t>>;
    static Stored store(PlanningOwnerAccess &, const JoinSelectionConfig &);
    static JoinSelectionConfig read(PlanningOwnerAccess &, const Stored &);
};
class JoinSelection final : public SparkStrategy, private catalyst::JoinSelectionHelper {
    using Stored = std::tuple<JoinSelectionConfig::Stored, cppgc::Member<const SparkPlannerBackend>>;
    struct GCArgs { Stored fields; };
    friend struct catalyst::NodeFactory<JoinSelection>;
    static GCArgs prepare(PlanningOwnerAccess &access, JoinSelectionConfig config, SparkPlannerBackend::Ptr backend) {
        return {{JoinSelectionConfig::store(access, config), access.member(backend)}};
    }
public:
    JoinSelection(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkStrategy(access), fields_(std::make_tuple(std::move(args.fields))) {}
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
    void Trace(cppgc::Visitor *v) const override { SparkStrategy::Trace(v); fields_.Trace(v); }
private:
    void check_hint_build_side(bool hint_only, const std::optional<catalyst::BuildSide> &,
        const catalyst::JoinType::Ptr &, const catalyst::JoinHint &, bool broadcast) const;
    void check_hint_non_equi_join(const catalyst::JoinHint &) const;
    JoinSelectionConfig config() const { auto access = catalyst::CurrentAccess::get(); return JoinSelectionConfig::read(access, std::get<0>(fields_.get<0>())); }
    SparkPlannerBackend::Ptr backend() const { return catalyst::CurrentAccess::get().local(std::get<1>(fields_.get<0>())); }
    catalyst::PlanningFields<Stored> fields_;
};
// SparkStrategies.scala:85-137. Source relative order is before BasicOperators.
class SpecialLimits final : public SparkStrategy {
    struct GCArgs { std::tuple<int32_t> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<SpecialLimits>;
    static Prepared prepare(PlanningOwnerAccess &, int32_t threshold = std::numeric_limits<int32_t>::max() - 15) { return {{{threshold}}}; }
public:
    SpecialLimits(PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkStrategy(access), fields_(std::move(args.fields)) {}
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
    void Trace(cppgc::Visitor *v) const override { SparkStrategy::Trace(v); fields_.Trace(v); }
private:
    std::optional<PhysicalPtr> plan_take_ordered(const catalyst::LogicalPlan::Ptr &) const;
    int32_t top_k_sort_fallback_threshold_value() const { return fields_.get<0>(); }
    catalyst::PlanningFields<int32_t> fields_;
};
// SparkStrategies.scala:665-691. Ordinary SQL windows and two-phase rank limits.
class Window final : public SparkStrategy {
    struct GCArgs { bool require_all; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<Window>;
    static Prepared prepare(PlanningOwnerAccess &, bool all = false) { return {{all}}; }
public:
    Window(PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkStrategy(access), require_all_(args.require_all) {}
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
private:
    const bool require_all_;
};
class WindowGroupLimit final : public SparkStrategy {
    struct GCArgs { bool require_all; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<WindowGroupLimit>;
    static Prepared prepare(PlanningOwnerAccess &, bool all = false) { return {{all}}; }
public:
    WindowGroupLimit(PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkStrategy(access), require_all_(args.require_all) {}
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
private:
    const bool require_all_;
};
// BasicOperators' currently migrated relational cases. Remaining source cases
// are not silently converted to one native whole-query operator.
// Remaining BasicOperators cases are not converted into one whole-query task.
class BasicOperators final : public SparkStrategy {
    struct GCArgs { std::tuple<std::optional<int32_t>> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<BasicOperators>;
    static Prepared prepare(PlanningOwnerAccess &, std::optional<int32_t> parallelism = {}) { return {{{parallelism}}}; }
public:
    BasicOperators(PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkStrategy(access), fields_(std::move(args.fields)) {}
    Candidates apply(const catalyst::LogicalPlan::Ptr &) const override;
    void Trace(cppgc::Visitor *v) const override { SparkStrategy::Trace(v); fields_.Trace(v); }
private:
    std::optional<int32_t> leaf_node_default_parallelism_value() const { return fields_.get<0>(); }
    catalyst::PlanningFields<std::optional<int32_t>> fields_;
};
// SparkStrategies.scala: common plan tagging path. The source's individual
// strategy objects not defined above and the default ordering remain unported,
// not stubbed.
class SparkStrategies : public catalyst::QueryPlanner<SparkPlan> {
protected:
    explicit SparkStrategies(PlanningOwnerAccess &access) noexcept : QueryPlanner(access) {}
public:
    Plans plan(const catalyst::LogicalPlan::Ptr &) const override;
};
} // namespace lemo::execution
