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
#include "cspark/catalyst/analysis/add_metadata_columns.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/hint_nodes.hpp"
#include "cspark/catalyst/expressions/metadata_attribute.hpp"
namespace cspark::catalyst {
LogicalPlan::Attributes AddMetadataColumns::get_metadata_attributes(const Ptr &plan) {
    LogicalPlan::Attributes result;
    for (const auto &root : plan->expressions()) root->foreach([&](const Expression::Ptr &e) {
        const auto attribute = CurrentAccess::get().cast<const Attribute>(e);
        if (!attribute) return;
        if (MetadataColumnHelper(attribute).is_metadata_col()) { result.push_back(attribute); return; }
        // An attribute resolved by an originating Dataset can predate the
        // metadata annotation. Recover the first child's original attribute.
        for (const auto &child : plan->children()) {
            for (const auto &metadata : child->metadata_output()) {
                if (metadata->expr_id() == attribute->expr_id()) { result.push_back(metadata); return; }
            }
        }
    });
    return result;
}
bool AddMetadataColumns::has_metadata_col(const Ptr &plan) {
    for (const auto &root : plan->expressions()) if (root->exists([&](const Expression::Ptr &e) {
        const auto attribute = CurrentAccess::get().cast<const Attribute>(e);
        if (!attribute) return false;
        if (MetadataColumnHelper(attribute).is_metadata_col()) return true;
        for (const auto &child : plan->children()) for (const auto &metadata : child->metadata_output())
            if (metadata->expr_id() == attribute->expr_id()) return true;
        return false;
    })) return true;
    return false;
}
LogicalPlan::Ptr AddMetadataColumns::add_metadata_col(const Ptr &plan,
    const std::unordered_set<ExprId, ExprIdHash> &required_ids) {
    const auto required = [&](const LogicalPlan::Attributes &metadata) {
        return std::any_of(metadata.begin(), metadata.end(), [&](const auto &a) { return required_ids.count(a->expr_id()) != 0; });
    };
    if (const auto *exposes = dynamic_cast<const ExposesMetadataColumnsBase *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        if (required(plan->metadata_output())) return exposes->with_metadata_columns();
    }
    if (const auto project = CurrentAccess::get().cast<const Project>(plan); project && required(project->metadata_output())) {
        const auto metadata = project->metadata_output();
        const auto projected_view = project->project_list();
        Project::ProjectList projected(projected_view.begin(), projected_view.end());
        // Source appends ALL metadata output when ANY required id matches.
        for (const auto &attribute : metadata) projected.push_back(MetadataColumnHelper(attribute).mark_as_allow_any_access());
        auto options = project->projection_options();
        options.empty_to_null_ordering_compatible = false;
        auto result = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(projected), add_metadata_col(project->child(), required_ids), options); }();
        result->copy_tags_from(*project);
        return result;
    }
    return plan->map_children([&](const Ptr &child) { return add_metadata_col(child, required_ids); });
}
LogicalPlan::Ptr AddMetadataColumns::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null AddMetadataColumns plan");
    return plan->resolve_operators_down_with_pruning([](const TreePatternBits &) { return true; }, rule_id(),
        [&](const Ptr &node) -> std::optional<Ptr> {
            if (dynamic_cast<const UnresolvedHint *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return node;
            if (node->children().empty() || !node->resolved() || !has_metadata_col(node)) return {};
            LogicalPlan::Attributes inputs;
            for (const auto &child : node->children()) { const auto output = child->output(); inputs.insert(inputs.end(), output.begin(), output.end()); }
            const auto input_set = AttributeSet::from_expressions(Expression::Children(inputs.begin(), inputs.end()));
            std::unordered_set<ExprId, ExprIdHash> required_ids;
            for (const auto &attribute : get_metadata_attributes(node)) if (!input_set.contains(*attribute)) required_ids.insert(attribute->expr_id());
            if (required_ids.empty()) return node;
            const auto rewritten = node->map_children([&](const Ptr &child) { return add_metadata_col(child, required_ids); });
            if (rewritten->same_output(*node)) return rewritten;
            const auto original_output = node->output();
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(original_output.begin(), original_output.end()), rewritten); }();
        });
}
} // namespace cspark::catalyst
