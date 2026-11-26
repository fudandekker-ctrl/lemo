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
#include "lemo/execution/adaptive/adaptive_spark_plan_helper.hpp"
#include "lemo/execution/adaptive/adaptive_spark_plan_exec.hpp"

namespace lemo::execution::adaptive {
SparkPlan::Children AdaptiveSparkPlanHelper::all_children(Ptr plan) {
    if (!plan) throw std::invalid_argument("adaptive traversal requires a physical plan");
    auto access = catalyst::CurrentAccess::get();
    if (auto adaptive = access.cast<const AdaptiveSparkPlanExec>(plan)) return {adaptive->executed_plan()};
    if (auto stage = access.cast<const QueryStageExec>(plan)) return {stage->plan()};
    const auto children = plan->children();
    return {children.begin(), children.end()};
}
SparkPlan::Children AdaptiveSparkPlanHelper::collect_leaves(Ptr plan) {
    return collect<Ptr>(plan, [](Ptr node) -> std::optional<Ptr> {
        return all_children(node).empty() ? std::optional<Ptr>(node) : std::nullopt;
    });
}
SparkPlan::Children AdaptiveSparkPlanHelper::subqueries_all(Ptr plan) {
    auto top = flat_map<Ptr>(plan, [](Ptr node) {
        const auto queries = node->subqueries();
        return SparkPlan::Children{queries.begin(), queries.end()};
    });
    auto result = top;
    for (auto query : top) {
        auto nested = subqueries_all(query);
        result.insert(result.end(), nested.begin(), nested.end());
    }
    return result;
}
SparkPlan::Ptr AdaptiveSparkPlanHelper::strip_aqe_plan(Ptr plan) {
    if (!plan) throw std::invalid_argument("adaptive stripping requires a physical plan");
    auto access = catalyst::CurrentAccess::get();
    if (auto adaptive = access.cast<const AdaptiveSparkPlanExec>(plan)) return strip_aqe_plan(adaptive->executed_plan());
    if (auto result = access.cast<const ResultQueryStageExec>(plan)) return result->plan();
    return plan;
}
} // namespace lemo::execution::adaptive
