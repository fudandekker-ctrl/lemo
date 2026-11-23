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
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/experimental_methods.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/datasources/v2/data_source_v2_strategy.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
namespace cspark::execution {
SparkPlanner::SparkPlanner(SparkPlannerSettings settings, SparkPlannerBackend backend,
        std::shared_ptr<sql::ExperimentalMethods> experimental)
    : settings_(std::move(settings)), experimental_methods_(std::move(experimental)) {
    if (!experimental_methods_) throw std::invalid_argument("SparkPlanner requires ExperimentalMethods");
    if (settings_->join_selection.join_selection.num_shuffle_partitions <= 0 ||
        (settings_->leaf_node_default_parallelism && *settings_->leaf_node_default_parallelism <= 0))
        throw std::invalid_argument("SparkPlanner partition counts must be positive");
    // SparkPlanner.scala:43-54, preserving relative order of the migrated batch
    // strategies. Other source/AQE/Python/cache/script families remain unsupported;
    // no placeholder strategy or whole-query fallback is installed for them.
    default_strategies_ = {
        std::make_shared<datasources::v2::DataSourceV2Strategy>(settings_->scan_projection),
        std::make_shared<SpecialLimits>(settings_->top_k_sort_fallback_threshold),
        std::make_shared<Aggregation>(std::move(backend.aggregate_factory), std::move(backend.normalize_key)),
        std::make_shared<Window>(), std::make_shared<WindowGroupLimit>(),
        std::make_shared<JoinSelection>(settings_->join_selection, std::move(backend.default_literal),
            std::move(backend.hash_key_support), std::move(backend.orderable_keys), std::move(backend.hint_error_handler)),
        std::make_shared<BasicOperators>(settings_->leaf_node_default_parallelism)};
}
const SparkPlannerSettings &SparkPlanner::settings() const {
    if (!settings_) throw std::logic_error("SparkPlanner session settings unavailable");
    return *settings_;
}
int32_t SparkPlanner::num_partitions() const { return settings().join_selection.join_selection.num_shuffle_partitions; }
std::vector<SparkPlanner::StrategyPtr> SparkPlanner::strategies() const {
    if (!settings_ || !experimental_methods_) throw std::logic_error("SparkPlanner default strategies unavailable");
    std::vector<StrategyPtr> result;
    for (const auto &strategy : experimental_methods_->extra_strategies()) result.push_back(strategy);
    auto extra = extra_planning_strategies();
    result.insert(result.end(), extra.begin(), extra.end());
    result.insert(result.end(), default_strategies_.begin(), default_strategies_.end());
    return result;
}
SparkPlanner::PhysicalPtr SparkPlanner::prune_filter_project(const NamedList &projects,
        const catalyst::Expression::Children &predicates, const PrunePushedDownFilters &prune,
        const ScanBuilder &build_scan) const {
    namespace c = catalyst;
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
        condition = condition ? std::make_shared<c::And>(condition, predicate) : predicate;
    }
    const bool scan_only = c::AttributeSet::from_expressions(
        c::Expression::Children(projected_attributes.begin(), projected_attributes.end())) == project_set &&
        filter_set.subset_of(project_set);
    SparkPlan::Attributes scan_attributes;
    if (scan_only) {
        // The source casts to Seq[Attribute] in this branch. Preserve the
        // actual projection objects and order; aliases must retain Project.
        for (const auto &project : projects) {
            auto attribute = std::dynamic_pointer_cast<const c::Attribute>(project);
            if (!attribute) throw std::logic_error("pruneFilterProject attribute-only branch contains an alias");
            scan_attributes.push_back(std::move(attribute));
        }
    } else scan_attributes = project_set.united(filter_set).to_seq();
    auto result = build_scan(scan_attributes);
    if (!result) throw std::invalid_argument("pruneFilterProject scan builder returned null");
    if (condition) result = std::make_shared<FilterExec>(std::move(condition), std::move(result));
    if (!scan_only) result = std::make_shared<ProjectExec>(projects, std::move(result));
    return result;
}
SparkPlanner::Placeholders SparkPlanner::collect_placeholders(const PhysicalPtr &plan) const {
    return plan->collect<std::pair<PhysicalPtr,catalyst::LogicalPlan::Ptr>>([](const PhysicalPtr &node)
        -> std::optional<std::pair<PhysicalPtr,catalyst::LogicalPlan::Ptr>> {
        if (auto placeholder = std::dynamic_pointer_cast<const PlanLater>(node)) return std::make_pair(node, placeholder->plan());
        return {};
    });
}
} // namespace cspark::execution
