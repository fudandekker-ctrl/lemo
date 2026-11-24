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
#include "cspark/catalyst/optimizer/collapse_window.hpp"
#include "cspark/catalyst/expressions/window_functions.hpp"
namespace cspark::catalyst {
namespace {
template<class Sequence> bool spec_compatible(const Sequence &left, const Sequence &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->semantic_equals(*right[i])) return false;
    return true;
}
bool windows_compatible(const Window &outer, const Window &inner) {
    return spec_compatible(outer.partition_spec(), inner.partition_spec()) &&
        spec_compatible(outer.order_spec(), inner.order_spec()) &&
        outer.references().intersect(inner.window_output_set()).empty() &&
        !outer.window_expressions().empty() && !inner.window_expressions().empty() &&
        window_function_type(outer.window_expressions().front()) == window_function_type(inner.window_expressions().front());
}
}
LogicalPlan::Ptr CollapseWindow::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null CollapseWindow plan");
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::WINDOW); },
        rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
        const auto outer = CurrentAccess::get().cast<const Window>(node);
        if (!outer) return {};
        const auto project = CurrentAccess::get().cast<const Project>(outer->child());
        const auto inner = CurrentAccess::get().cast<const Window>(project ? project->child() : outer->child());
        if (!inner || !windows_compatible(*outer, *inner)) return {};
        if (project && !outer->references().subset_of(inner->child()->output_set())) return {};
        auto expressions = inner->window_expressions();
        const auto outer_expressions = outer->window_expressions();
        expressions.insert(expressions.end(), outer_expressions.begin(), outer_expressions.end());
        auto merged = [&] { auto access = CurrentAccess::get(); return NodeFactory<Window>::make(access, expressions, outer->partition_spec(), outer->order_spec(), inner->child(), outer->hint()); }();
        if (!project) return merged;
        const auto projects_view = project->project_list();
        Project::ProjectList projects(projects_view.begin(), projects_view.end());
        for (const auto &attribute : outer->window_output_set().to_seq()) projects.push_back(attribute);
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, projects, merged, project->projection_options()); }();
    });
}
} // namespace cspark::catalyst
