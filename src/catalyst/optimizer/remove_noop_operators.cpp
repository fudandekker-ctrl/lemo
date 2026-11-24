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
#include "cspark/catalyst/optimizer/remove_noop_operators.hpp"
#include "cspark/catalyst/util/schema_utils.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr RemoveNoopOperators::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null RemoveNoopOperators plan");
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::PROJECT) || bits.contains_pattern(TreePattern::WINDOW);
    }, rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
        if (const auto project = CurrentAccess::get().cast<const Project>(node)) {
            if (project->child()->same_output(*project)) {
                const auto &list = project->project_list().to_vector(); std::vector<std::string> names;
                for (const auto &field : list) names.push_back(field->name());
                Ptr child = project->child();
                if (const auto lower = CurrentAccess::get().cast<const Project>(child))
                    child = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, schema_utils::restore_original_output_names(lower->project_list().to_vector(), names), lower->child(), lower->projection_options()); }();
                else if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(child))
                    child = [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, aggregate->grouping_expressions(), schema_utils::restore_original_output_names(aggregate->aggregate_expressions(), names), aggregate->child(), aggregate->hint()); }();
                const auto output = child->output(); bool same_names = true;
                for (size_t i = 0; i < std::min(output.size(), list.size()); ++i) if (output[i]->name() != list[i]->name()) { same_names = false; break; }
                return same_names ? child : node;
            }
        }
        if (const auto window = CurrentAccess::get().cast<const Window>(node)) if (window->window_expressions().empty()) return window->child();
        return {};
    });
}
} // namespace cspark::catalyst
