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
#include "lemo/catalyst/analysis/resolve_references_in_sort.hpp"
namespace lemo::catalyst {
namespace {
SortOrder::Ordering as_orders(const Expression::Children &expressions) {
    SortOrder::Ordering result;
    for (const auto &e : expressions) {
        auto order = CurrentAccess::get().cast<const SortOrder>(e);
        if (!order) throw std::logic_error("Sort reference resolution must retain SortOrder");
        result.push_back(std::move(order));
    }
    return result;
}
bool same_output(const LogicalPlan::Attributes &a, const LogicalPlan::Attributes &b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
}
LogicalPlan::Ptr ResolveReferencesInSort::apply(const PlanningBorrow<const Sort> &sort) const {
    if (!sort) throw std::invalid_argument("null ResolveReferencesInSort input");
    Expression::Children basic;
    for (const auto &order : sort->order()) basic.push_back(resolve_expression_by_plan_output(order, sort->child()));
    auto aggregate_plan = sort->child();
    if (const auto filter = CurrentAccess::get().cast<const Filter>(sort->child());
        filter && dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = filter->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) aggregate_plan = filter->child();
    Expression::Children with_aggregate;
    for (const auto &e : basic) with_aggregate.push_back(resolve_col_with_agg(e, aggregate_plan));
    auto resolved_inputs = resolve_exprs_and_add_missing_attrs(with_aggregate, sort->child());
    auto &missing_resolved = resolved_inputs.first;
    auto &child = resolved_inputs.second;
    const auto all_resolved = resolve_order_by_all(sort->global(), child, as_orders(missing_resolved));
    Expression::Children final;
    for (const auto &order : all_resolved) final.push_back(resolve_cols_last_resort(order));
    return project_original_output(sort, as_orders(final), child);
}
LogicalPlan::Ptr ResolveReferencesInSort::apply_bound(const PlanningBorrow<const Sort> &sort) {
    if (!sort) throw std::invalid_argument("null bound Sort input");
    const auto order = sort->order();
    // SortOrder also needs the backend's ordering certificate to be resolved.
    // Propagate its already-bound value expressions before that certificate
    // can be acquired against the expanded input. Include same-order keys.
    Expression::Children values;
    for (const auto &key : order)
        for (const auto &value : key->children()) values.push_back(value);
    auto resolved = add_missing_attrs_for_bound_exprs(values, sort->child());
    return project_original_output(sort, order, resolved.second);
}
LogicalPlan::Ptr ResolveReferencesInSort::project_original_output(const PlanningBorrow<const Sort> &sort,
        SortOrder::Ordering orders, const LogicalPlan::Ptr &child) {
    const auto old_output = sort->child()->output();
    if (same_output(old_output, child->output()))
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Sort>::make(access, orders, sort->global(), sort->child(), sort->hint()); }();
    auto result = [&] { auto access = CurrentAccess::get(); return NodeFactory<Sort>::make(access, orders, sort->global(), child, sort->hint()); }();
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(old_output.begin(), old_output.end()), std::move(result)); }();
}
SortOrder::Ordering ResolveReferencesInSort::resolve_order_by_all(bool global, const LogicalPlan::Ptr &child,
        const SortOrder::Ordering &orders) const {
    if (!global || orders.size() != 1) return orders;
    const auto u = CurrentAccess::get().cast<const UnresolvedAttribute>(orders[0]->child());
    if (!u || u->name_parts().size() != 1) return orders;
    const auto &name = u->name_parts()[0];
    const bool all = name.size() == 3 && (name[0] == 'a' || name[0] == 'A') &&
        (name[1] == 'l' || name[1] == 'L') && (name[2] == 'l' || name[2] == 'L');
    if (!all) return orders;
    SortOrder::Ordering expanded;
    for (const auto &attribute : child->output()) {
        const auto original = orders[0]->children();
        Expression::Children children(original.begin(), original.end()); children[0] = attribute;
        const auto replacement = CurrentAccess::get().cast<const SortOrder>(orders[0]->with_new_children(std::move(children)));
        if (!replacement) throw std::logic_error("ORDER BY ALL copy lost SortOrder");
        expanded.push_back(replacement);
    }
    return expanded;
}
} // namespace lemo::catalyst
