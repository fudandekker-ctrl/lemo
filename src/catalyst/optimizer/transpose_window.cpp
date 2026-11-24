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
#include "cspark/catalyst/optimizer/transpose_window.hpp"
namespace cspark::catalyst {
namespace {
bool windows_compatible(const Window &outer, const Window &inner) {
    if (!outer.references().intersect(inner.window_output_set()).empty()) return false;
    for (const auto &expression : outer.expressions()) if (!expression->deterministic()) return false;
    for (const auto &expression : inner.expressions()) if (!expression->deterministic()) return false;
    if (outer.partition_spec().size() >= inner.partition_spec().size()) return false;
    for (const auto &key : outer.partition_spec()) {
        if ([&] { const auto planning_range_0 = inner.partition_spec(); return std::none_of(planning_range_0.begin(), planning_range_0.end(),
                         [&](const Expression::Ptr &other) { return key->semantic_equals(*other); }); }()) return false;
    }
    return true;
}
}
LogicalPlan::Ptr TransposeWindow::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null TransposeWindow plan");
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::WINDOW); },
        rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto outer = CurrentAccess::get().cast<const Window>(node);
        if (!outer) return {};
        const auto project = CurrentAccess::get().cast<const Project>(outer->child());
        const auto inner = CurrentAccess::get().cast<const Window>(project ? project->child() : outer->child());
        if (!inner || !windows_compatible(*outer, *inner)) return {};
        if (project && !outer->references().subset_of(inner->child()->output_set())) return {};
        auto swapped = inner->with_new_children({outer->with_new_children({inner->child()})});
        Project::ProjectList projects;
        if (project) {
            projects = project->project_list().to_vector();
            for (const auto &attribute : outer->window_output_set().to_seq()) projects.push_back(attribute);
        } else {
            const auto output = outer->output();
            projects.assign(output.begin(), output.end());
        }
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, projects, swapped, project ? project->projection_options() : options_value()); }();
    });
}
} // namespace cspark::catalyst
