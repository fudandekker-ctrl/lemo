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
#include "cspark/execution/remove_redundant_projects.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/execution/aggregate/base_aggregate_exec.hpp"
#include "cspark/execution/joins/base_join_exec.hpp"
#include "cspark/execution/expand_exec.hpp"
#include <optional>
namespace cspark::execution {
namespace {
using AggregateList = std::vector<PlanningBorrow<const catalyst::AggregateExpression>>;
using OrderedAggregate = aggregate::BaseAggregateExec<PartitioningPreservingUnaryExecNode<OrderPreservingUnaryExecNode>>;
std::optional<AggregateList> aggregate_expressions(const SparkPlan &plan) {
    if (const auto *node = dynamic_cast<const aggregate::BaseAggregateExec<> *>(&plan)) return node->aggregate_expressions();
    if (const auto *node = dynamic_cast<const OrderedAggregate *>(&plan)) return node->aggregate_expressions();
    return {};
}
}
RemoveRedundantProjects::Ptr RemoveRedundantProjects::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null RemoveRedundantProjects plan");
    return enabled() ? remove_project(plan, true) : plan;
}
bool RemoveRedundantProjects::can_pass_through(const SparkPlan &plan) {
    // WindowExec passthrough remains a separate cleanup todo. Unknown nodes require ordered input.
    return dynamic_cast<const FilterExec *>(&plan) || dynamic_cast<const joins::BaseJoinExec *>(&plan) ||
        dynamic_cast<const ExpandExec *>(&plan);
}
bool RemoveRedundantProjects::can_remove(const ProjectExec &project, const SparkPlan &child) {
    const auto ours = project.logical_link(), theirs = child.logical_link();
    return !ours || (theirs && ours->fast_equals(*theirs));
}
bool RemoveRedundantProjects::is_redundant(const ProjectExec &project, const SparkPlan &child, bool require_ordering) {
    auto output = project.output(), child_output = child.output();
    if (output.size() != child_output.size()) return false;
    if (!require_ordering) {
        const auto by_id = [](const auto &left, const auto &right) { return left->expr_id().id < right->expr_id().id; };
        std::stable_sort(output.begin(), output.end(), by_id);
        std::stable_sort(child_output.begin(), child_output.end(), by_id);
    }
    for (size_t i = 0; i < output.size(); ++i) {
        // Spark compares numeric ids. Cross-instance C++ plans additionally
        // require their full ExprId identity; a collision keeps the Project.
        if (output[i]->expr_id() != child_output[i]->expr_id() ||
            (!output[i]->nullable() && child_output[i]->nullable())) return false;
    }
    return true;
}
RemoveRedundantProjects::Ptr RemoveRedundantProjects::remove_project(const Ptr &plan, bool require_ordering) const {
    if (const auto project = catalyst::CurrentAccess::get().cast<const ProjectExec>(plan)) {
        if (is_redundant(*project, *project->child(), require_ordering) && can_remove(*project, *project->child())) {
            auto result = remove_project(project->child(), require_ordering);
            const auto logical = project->child()->logical_link();
            if (!logical) throw std::logic_error("RemoveRedundantProjects requires removed Project child's logical link");
            result->set_logical_link(logical);
            return result;
        }
        return project->map_children([&](const Ptr &child) { return remove_project(child, false); });
    }
    if (const auto expressions = aggregate_expressions(*plan)) {
        const bool keep_ordering = std::any_of(expressions->begin(), expressions->end(), [](const auto &expression) {
            return expression->mode() == catalyst::AggregateMode::Final || expression->mode() == catalyst::AggregateMode::PartialMerge;
        });
        return plan->map_children([&](const Ptr &child) { return remove_project(child, keep_ordering); });
    }
    const bool required = can_pass_through(*plan) ? require_ordering : true;
    return plan->map_children([&](const Ptr &child) { return remove_project(child, required); });
}
} // namespace cspark::execution
