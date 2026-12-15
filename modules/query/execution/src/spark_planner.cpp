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
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/columnar/in_memory_scans.hpp"
#include "lemo/execution/adaptive/logical_query_stage_strategy.hpp"
#include "lemo/execution/datasources/v2/data_source_v2_strategy.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
namespace lemo::execution {
SparkPlannerSettings::Stored SparkPlannerSettings::store(PlanningOwnerAccess &access, const SparkPlannerSettings &value) {
    return {JoinSelectionConfig::store(access, value.join_selection),
        catalyst::FieldCodec<catalyst::CollapseProjectOptions>::store(access, value.scan_projection),
        value.leaf_node_default_parallelism, value.top_k_sort_fallback_threshold, value.require_all_cluster_keys, value.state_aggregates};
}
SparkPlannerSettings SparkPlannerSettings::read(PlanningOwnerAccess &access, const Stored &stored) {
    return {JoinSelectionConfig::read(access, std::get<0>(stored)),
        catalyst::FieldRead<catalyst::CollapseProjectOptionsStored>::read(access, std::get<1>(stored)),
        std::get<2>(stored), std::get<3>(stored), std::get<4>(stored), std::get<5>(stored)};
}
SparkPlanner::GCBase SparkPlanner::prepare_planner(PlanningOwnerAccess &access, SparkPlannerSettings settings,
        SparkPlannerBackend::Ptr backend, PlanningBorrow<const sql::ExperimentalMethods> experimental) {
    if (!experimental) throw std::invalid_argument("SparkPlanner requires ExperimentalMethods");
    if (settings.join_selection.join_selection.num_shuffle_partitions <= 0 ||
        (settings.leaf_node_default_parallelism && *settings.leaf_node_default_parallelism <= 0))
        throw std::invalid_argument("SparkPlanner partition counts must be positive");
    auto stored_settings = SparkPlannerSettings::store(access, settings);
    auto stored_experimental = access.member(experimental);
    const auto defaults = catalyst::ExtractEquiJoinKeys::DefaultLiteralFactory::make(access,
        std::tuple<SparkPlannerBackend::Ptr>{backend},
        +[](PlanningOwnerAccess &, const std::tuple<SparkPlannerBackend::Ptr> &captures,
                const catalyst::Expression::Ptr &key) {
            return std::get<0>(captures)->default_literal(key);
        });
    std::vector<StrategyPtr> strategies{
        catalyst::NodeFactory<adaptive::LogicalQueryStageStrategy>::make(access, defaults, settings.join_selection,
            SparkPlannerBackend::broadcast_hash_key_support(access, backend)),
        catalyst::NodeFactory<NativeFunctionEvals>::make(access),
        catalyst::NodeFactory<datasources::v2::DataSourceV2Strategy>::make(access, settings.scan_projection),
        catalyst::NodeFactory<SpecialLimits>::make(access, settings.top_k_sort_fallback_threshold),
        catalyst::NodeFactory<Aggregation>::make(access, backend, settings.state_aggregates),
        catalyst::NodeFactory<Window>::make(access, settings.require_all_cluster_keys),
        catalyst::NodeFactory<WindowGroupLimit>::make(access, settings.require_all_cluster_keys),
        catalyst::NodeFactory<JoinSelection>::make(access, settings.join_selection, backend),
        catalyst::NodeFactory<columnar::InMemoryScans>::make(access, settings.scan_projection),
        catalyst::NodeFactory<BasicOperators>::make(access, settings.leaf_node_default_parallelism)};
    StrategyStorage stored_strategies;
    stored_strategies.reserve(strategies.size());
    for (auto strategy : strategies) stored_strategies.push_back(access.member(strategy));
    return {{std::move(stored_settings), stored_experimental, std::move(stored_strategies)}};
}
SparkPlanner::SparkPlanner(PlanningOwnerAccess &access, GCBase &&args) noexcept
    : SparkStrategies(access), fields_(std::make_tuple(std::move(args.fields))) {}
SparkPlannerSettings SparkPlanner::settings() const {
    const auto &stored = std::get<0>(fields_.get<0>());
    if (!stored) throw std::logic_error("SparkPlanner session settings unavailable");
    auto access = catalyst::CurrentAccess::get(); return SparkPlannerSettings::read(access, *stored);
}
int32_t SparkPlanner::num_partitions() const { return settings().join_selection.join_selection.num_shuffle_partitions; }
std::vector<SparkPlanner::StrategyPtr> SparkPlanner::strategies() const {
    auto access = catalyst::CurrentAccess::get();
    auto experimental = access.local(std::get<1>(fields_.get<0>()));
    if (!std::get<0>(fields_.get<0>()) || !experimental) throw std::logic_error("SparkPlanner default strategies unavailable");
    const auto experimental_strategies = experimental->extra_strategies();
    std::vector<StrategyPtr> result(experimental_strategies.begin(), experimental_strategies.end());
    auto extra = extra_planning_strategies(); result.insert(result.end(), extra.begin(), extra.end());
    for (const auto &strategy : std::get<2>(fields_.get<0>())) result.push_back(access.local(strategy));
    return result;
}
SparkPlanner::PhysicalPtr SparkPlanner::prune_filter_project(const NamedList &projects,
        const catalyst::Expression::Children &predicates, const PrunePushedDownFilters &prune,
        const ScanBuilder &build_scan) const {
    namespace c = catalyst;
    auto access = c::CurrentAccess::get();
    if (!prune || !build_scan) throw std::invalid_argument("pruneFilterProject requires scan collaborators");
    SparkPlan::Attributes projected_attributes;
    c::AttributeSet project_set;
    for (const auto &project : projects) {
        if (!project) throw std::invalid_argument("pruneFilterProject requires named projections");
        projected_attributes.push_back(project->to_attribute());
        project_set = project_set.united(project->references());
    }
    for (const auto &predicate : predicates)
        if (!predicate) throw std::invalid_argument("pruneFilterProject requires filter expressions");
    const auto filter_set = c::AttributeSet::from_expressions(predicates);
    c::Expression::Ptr condition;
    for (const auto &predicate : prune(predicates)) {
        if (!predicate) throw std::invalid_argument("pruneFilterProject filter pruning returned null");
        condition = condition ? catalyst::NodeFactory<c::And>::make(access, condition, predicate) : predicate;
    }
    const bool scan_only = c::AttributeSet::from_expressions(
        c::Expression::Children(projected_attributes.begin(), projected_attributes.end())) == project_set &&
        filter_set.subset_of(project_set);
    SparkPlan::Attributes scan_attributes;
    if (scan_only) {
        // The source casts to Seq[Attribute] in this branch. Preserve the
        // actual projection objects and order; aliases must retain Project.
        for (const auto &project : projects) {
            auto attribute = catalyst::CurrentAccess::get().cast<const c::Attribute>(project);
            if (!attribute) throw std::logic_error("pruneFilterProject attribute-only branch contains an alias");
            scan_attributes.push_back(std::move(attribute));
        }
    } else scan_attributes = project_set.united(filter_set).to_seq();
    auto result = build_scan(scan_attributes);
    if (!result) throw std::invalid_argument("pruneFilterProject scan builder returned null");
    if (condition) result = catalyst::NodeFactory<FilterExec>::make(access, std::move(condition), std::move(result));
    if (!scan_only) result = catalyst::NodeFactory<ProjectExec>::make(access, projects, std::move(result));
    return result;
}
SparkPlanner::Placeholders SparkPlanner::collect_placeholders(const PhysicalPtr &plan) const {
    return plan->collect<std::pair<PhysicalPtr,catalyst::LogicalPlan::Ptr>>([](const PhysicalPtr &node)
        -> std::optional<std::pair<PhysicalPtr,catalyst::LogicalPlan::Ptr>> {
        if (auto placeholder = catalyst::CurrentAccess::get().cast<const PlanLater>(node)) return std::make_pair(node, placeholder->plan());
        return {};
    });
}
} // namespace lemo::execution
