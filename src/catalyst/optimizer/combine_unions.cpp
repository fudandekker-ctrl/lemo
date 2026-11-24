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
#include "cspark/catalyst/optimizer/combine_unions.hpp"
#include "cspark/catalyst/optimizer/push_projection_through_union.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"
namespace cspark::catalyst {
namespace {
template<class Nodes> CollapseProject::NamedList named_fields(const Nodes &nodes) { return {nodes.begin(), nodes.end()}; }
bool all_output_keys(const Deduplicate &dedup, const Union &u) {
    return AttributeSet::from_expressions(Expression::Children(dedup.keys().begin(), dedup.keys().end())) == u.output_set();
}
bool deterministic(const Project &project) { return std::all_of(project.project_list().begin(), project.project_list().end(), [](const auto &e) { return e->deterministic(); }); }
bool correlated(const Project &project) { return std::any_of(project.project_list().begin(), project.project_list().end(), [](const auto &e) { return SubqueryExpression<LogicalPlan>::has_correlated_subquery(*e); }); }
}
LogicalPlan::Ptr CombineUnions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null CombineUnions plan");
    return plan->transform_down_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::UNION) || bits.contains_pattern(TreePattern::DISTINCT_LIKE);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto *u = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return flatten_union(*u, false);
        if (const auto *distinct = dynamic_cast<const Distinct *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
            if (const auto *u = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = distinct->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Distinct>::make(access, flatten_union(*u, true)); }();
        if (const auto *dedup = dynamic_cast<const Deduplicate *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
            if (const auto *u = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = dedup->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) if (all_output_keys(*dedup, *u)) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Deduplicate>::make(access, dedup->keys(), flatten_union(*u, true)); }();
        // DeduplicateWithinWatermark belongs to the excluded streaming domain.
        return {};
    });
}
PlanningBorrow<const Union> CombineUnions::flatten_union(const Union &top, bool flatten_distinct) const {
    LogicalPlan::Children stack{top.self()}, flattened;
    const auto compatible = [&](const Union &u) { return u.by_name() == top.by_name() && u.allow_missing_col() == top.allow_missing_col(); };
    const auto push = [&](const auto &children) { for (size_t index = children.size(); index > 0; --index) stack.push_back(children[index - 1]); };
    while (!stack.empty()) {
        const auto node = stack.back(); stack.pop_back();
        if (const auto *upper = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (const auto *lower = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = upper->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
                if (collapse()->can_collapse_expressions(Expression::Children(upper->project_list().begin(), upper->project_list().end()), named_fields(lower->project_list()), false) && !correlated(*upper) && !correlated(*lower)) {
                    auto options = lower->projection_options(); options.empty_to_null_ordering_compatible = false;
                    stack.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, CollapseProject::build_cleaned_project_list(named_fields(upper->project_list()), named_fields(lower->project_list())), lower->child(), options); }()); continue;
                }
            }
        }
        if (const auto *distinct = dynamic_cast<const Distinct *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (const auto *u = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = distinct->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) if (flatten_distinct && compatible(*u)) { push(u->children()); continue; }
        }
        if (const auto *dedup = dynamic_cast<const Deduplicate *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (const auto *u = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = dedup->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) if (flatten_distinct && compatible(*u) && all_output_keys(*dedup, *u)) { push(u->children()); continue; }
        }
        if (const auto *u = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) if (compatible(*u)) { push(u->children()); continue; }
        if (const auto *project = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (const auto *distinct = dynamic_cast<const Distinct *>([&] { const auto planning_checked_borrow = project->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
                if (const auto *u = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = distinct->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
                    if (deterministic(*project) && !u->children().empty() && flatten_distinct && compatible(*u)) { push(PushProjectionThroughUnion::push_projection_through_union(named_fields(project->project_list()), *u, project->projection_options())); continue; }
            }
            if (const auto *dedup = dynamic_cast<const Deduplicate *>([&] { const auto planning_checked_borrow = project->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
                if (const auto *u = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = dedup->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
                    if (deterministic(*project) && flatten_distinct && compatible(*u) && all_output_keys(*dedup, *u)) { push(PushProjectionThroughUnion::push_projection_through_union(named_fields(project->project_list()), *u, project->projection_options())); continue; }
            }
            if (const auto *u = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = project->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
                if (deterministic(*project) && !u->children().empty() && compatible(*u)) { push(PushProjectionThroughUnion::push_projection_through_union(named_fields(project->project_list()), *u, project->projection_options())); continue; }
        }
        flattened.push_back(node);
    }
    // Source copy(children=...) changes arity; with_new_children is fixed-arity.
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Union>::make(access, std::move(flattened), top.by_name(), top.allow_missing_col(), top.options()); }();
}
} // namespace cspark::catalyst
