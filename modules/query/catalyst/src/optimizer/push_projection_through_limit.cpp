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
#include "lemo/catalyst/optimizer/push_projection_through_limit.hpp"
#include <algorithm>

namespace lemo::catalyst {
LogicalPlan::Ptr PushProjectionThroughLimit::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null PushProjectionThroughLimit plan");
    // Preserve the source's top-down traversal and default (unknown) RuleId.
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_all_patterns({TreePattern::PROJECT, TreePattern::LIMIT});
    }, unknown_rule_id, [](const Ptr &node) -> std::optional<Ptr> {
        const auto project = CurrentAccess::get().cast<const Project>(node);
        if (!project) return {};
        const auto global = CurrentAccess::get().cast<const GlobalLimit>(project->child());
        const auto local = CurrentAccess::get().cast<const LocalLimit>(
            global ? global->child() : project->child());
        if (!local || local->get_tag_value(preserve_evaluation_boundary_tag) ||
            ![&] { const auto planning_range_0 = project->project_list(); return std::all_of(planning_range_0.begin(), planning_range_0.end(),
                [](const auto &expression) { return expression->deterministic(); }); }()) return {};
        // Existing copies retain expression identities, query options and tags;
        // relation-specific alias ordering proofs are invalidated by the nodes.
        const auto pushed = project->with_new_children({local->child()});
        const auto limit = local->with_new_children({pushed});
        return global ? global->with_new_children({limit}) : limit;
    });
}
} // namespace lemo::catalyst
