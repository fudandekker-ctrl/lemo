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
#include "cspark/catalyst/planning/operation_patterns.hpp"
#include "cspark/catalyst/plans/logical/hint_nodes.hpp"

namespace cspark::catalyst {
OperationHelper::IntermediateType OperationHelper::collect_projects_and_filters(const LogicalPlan::Ptr &plan, bool always_inline) const {
    if (!plan) throw std::invalid_argument("null operation pattern plan");
    const auto empty = [&]() -> IntermediateType { return {std::nullopt, {}, plan, {}}; };
    if (const auto *project = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        auto collected = collect_projects_and_filters(project->child(), always_inline);
        const Expression::Children fields(project->project_list().begin(), project->project_list().end());
        if (!collapse()->can_collapse_expressions(fields, collected.aliases, always_inline)) return empty();
        NamedList replaced;
        for (const auto &field : project->project_list()) replaced.push_back(replace_alias_but_keep_name(field, collected.aliases));
        auto aliases = get_alias_map(replaced);
        return {std::move(replaced), std::move(collected.filters), std::move(collected.child), std::move(aliases)};
    }
    if (const auto *filter = dynamic_cast<const Filter *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        auto collected = collect_projects_and_filters(filter->child(), always_inline);
        const bool deterministic_projects = !collected.fields || std::all_of(collected.fields->begin(), collected.fields->end(),
            [](const auto &field) { return field->deterministic(); });
        if (!deterministic_projects || !collapse()->can_collapse_expressions({filter->condition()}, collected.aliases, always_inline)) return empty();
        const bool include = collected.filters.empty() || (collected.filters.back()->deterministic() && filter->condition()->deterministic());
        if (!include && !collect_all_filters()) return empty();
        collected.filters.push_back(replace_alias(filter->condition(), collected.aliases));
        return collected;
    }
    if (const auto *hint = dynamic_cast<const ResolvedHint *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return collect_projects_and_filters(hint->child(), always_inline);
    return empty();
}
OperationHelper::NamedList OperationHelper::final_fields(const IntermediateType &collected) {
    if (collected.fields) return *collected.fields;
    const auto output = collected.child->output();
    return {output.begin(), output.end()};
}
std::optional<PhysicalOperation::Result> PhysicalOperation::unapply(const LogicalPlan::Ptr &plan) const {
    auto collected = collect_projects_and_filters(plan, always_inline());
    if (collected.filters.size() > 1 && !std::all_of(collected.filters.begin(), collected.filters.end(),
            [](const auto &filter) { return filter->deterministic(); }))
        throw std::logic_error("PhysicalOperation collected non-combinable filters");
    Expression::Children filters;
    for (const auto &condition : collected.filters) {
        const auto predicates = split_conjunctive_predicates(condition);
        filters.insert(filters.end(), predicates.begin(), predicates.end());
    }
    return Result{final_fields(collected), std::move(filters), std::move(collected.child)};
}
std::optional<ScanOperation::Result> ScanOperation::unapply(const LogicalPlan::Ptr &plan) const {
    auto collected = collect_projects_and_filters(plan, always_inline());
    size_t push_count = 0;
    if (!collected.filters.empty()) {
        if (collected.filters.front()->deterministic()) {
            while (push_count < collected.filters.size() && collected.filters[push_count]->deterministic()) ++push_count;
        } else push_count = 1;
    }
    Expression::Children push_down;
    for (size_t i = 0; i < push_count; ++i) {
        const auto predicates = split_conjunctive_predicates(collected.filters[i]);
        push_down.insert(push_down.end(), predicates.begin(), predicates.end());
    }
    Expression::Children stay_up(collected.filters.begin() + push_count, collected.filters.end());
    return Result{final_fields(collected), std::move(stay_up), std::move(push_down), std::move(collected.child)};
}
} // namespace cspark::catalyst
