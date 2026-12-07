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
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/catalyst/optimizer/collapse_project.hpp"
#include "lemo/execution/experimental_methods.hpp"
namespace lemo::sql { class ExperimentalMethods; }
namespace lemo::execution {
// Immutable query configuration supplied by the session owner. Mapping the
// production SQLConf into this snapshot belongs to that owner, not the planner.
struct SparkPlannerSettings {
    JoinSelectionConfig join_selection;
    catalyst::CollapseProjectOptions scan_projection;
    std::optional<int32_t> leaf_node_default_parallelism;
    int32_t top_k_sort_fallback_threshold = std::numeric_limits<int32_t>::max() - 15;
    // Captured by the query owner for aggregate and Window requirements.
    bool require_all_cluster_keys = false;
    bool state_aggregates = true;
    using Stored = std::tuple<JoinSelectionConfig::Stored, catalyst::CollapseProjectOptionsStored,
        std::optional<int32_t>, int32_t, bool, bool>;
    static Stored store(PlanningOwnerAccess &, const SparkPlannerSettings &);
    static SparkPlannerSettings read(PlanningOwnerAccess &, const Stored &);
};
class SparkPlanner : public SparkStrategies {
    using StrategyStorage = std::vector<cppgc::Member<const catalyst::GenericStrategy<SparkPlan>>>;
    using Stored = std::tuple<std::optional<SparkPlannerSettings::Stored>, cppgc::Member<const sql::ExperimentalMethods>, StrategyStorage>;
protected:
    struct GCBase { Stored fields; };
    static GCBase prepare_planner(PlanningOwnerAccess &, SparkPlannerSettings, SparkPlannerBackend::Ptr,
        PlanningBorrow<const sql::ExperimentalMethods>);
    SparkPlanner(PlanningOwnerAccess &, GCBase &&) noexcept;
private:
    struct GCArgs { GCBase base; };
    friend struct catalyst::NodeFactory<SparkPlanner>;
    static GCArgs prepare(PlanningOwnerAccess &access, SparkPlannerSettings settings, SparkPlannerBackend::Ptr backend,
        PlanningBorrow<const sql::ExperimentalMethods> experimental) {
        return {prepare_planner(access, std::move(settings), backend, experimental)};
    }
public:
    SparkPlanner(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkPlanner(access, std::move(args.base)) {}
    void Trace(cppgc::Visitor *v) const override { SparkStrategies::Trace(v); fields_.Trace(v); }
    std::vector<StrategyPtr> strategies() const override;
    virtual std::vector<StrategyPtr> extra_planning_strategies() const { return {}; }
    SparkPlannerSettings settings() const;
    int32_t num_partitions() const;
    using NamedList = std::vector<PlanningBorrow<const catalyst::NamedExpression>>;
    using PrunePushedDownFilters = std::function<catalyst::Expression::Children(const catalyst::Expression::Children &)>;
    using ScanBuilder = std::function<PhysicalPtr(const SparkPlan::Attributes &)>;
    PhysicalPtr prune_filter_project(const NamedList &, const catalyst::Expression::Children &,
        const PrunePushedDownFilters &, const ScanBuilder &) const;
protected:
    // Existing derived planners may provide their own source strategies hook.
    // An unconfigured base cannot supply a fake default sequence or settings.
    explicit SparkPlanner(PlanningOwnerAccess &access) noexcept : SparkStrategies(access), fields_(std::make_tuple(Stored{std::nullopt, nullptr, StrategyStorage{}})) {}
    Placeholders collect_placeholders(const PhysicalPtr &) const override;
    Plans prune_plans(Plans plans) const override { return plans; }
private:
    catalyst::PlanningFields<Stored> fields_;
};
} // namespace lemo::execution
