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
#include "cspark/catalyst/analysis/resolve_references_in_sort.hpp"
namespace cspark::catalyst {
namespace {
SortOrder::Ordering as_orders(const Expression::Children &expressions) {
    SortOrder::Ordering result;
    for (const auto &e : expressions) {
        auto order = std::dynamic_pointer_cast<const SortOrder>(e);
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
LogicalPlan::Ptr ResolveReferencesInSort::apply(const std::shared_ptr<const Sort> &sort) const {
    if (!sort) throw std::invalid_argument("null ResolveReferencesInSort input");
    Expression::Children basic;
    for (const auto &order : sort->order()) basic.push_back(resolve_expression_by_plan_output(order, sort->child()));
    auto aggregate_plan = sort->child();
    if (const auto filter = std::dynamic_pointer_cast<const Filter>(sort->child());
        filter && dynamic_cast<const Aggregate *>(filter->child().get())) aggregate_plan = filter->child();
    Expression::Children with_aggregate;
    for (const auto &e : basic) with_aggregate.push_back(resolve_col_with_agg(e, aggregate_plan));
    auto [missing_resolved, child] = resolve_exprs_and_add_missing_attrs(with_aggregate, sort->child());
    const auto all_resolved = resolve_order_by_all(sort->global(), child, as_orders(missing_resolved));
    Expression::Children final;
    for (const auto &order : all_resolved) final.push_back(resolve_cols_last_resort(order));
    const auto orders = as_orders(final);
    const auto old_output = sort->child()->output();
    if (same_output(old_output, child->output()))
        return std::make_shared<Sort>(orders, sort->global(), sort->child(), sort->hint());
    auto result = std::make_shared<Sort>(orders, sort->global(), child, sort->hint());
    return std::make_shared<Project>(Project::ProjectList(old_output.begin(), old_output.end()), std::move(result));
}
SortOrder::Ordering ResolveReferencesInSort::resolve_order_by_all(bool global, const LogicalPlan::Ptr &child,
        const SortOrder::Ordering &orders) const {
    if (!global || orders.size() != 1) return orders;
    const auto u = std::dynamic_pointer_cast<const UnresolvedAttribute>(orders[0]->child());
    if (!u || u->name_parts().size() != 1) return orders;
    const auto &name = u->name_parts()[0];
    const bool all = name.size() == 3 && (name[0] == 'a' || name[0] == 'A') &&
        (name[1] == 'l' || name[1] == 'L') && (name[2] == 'l' || name[2] == 'L');
    if (!all) return orders;
    SortOrder::Ordering expanded;
    for (const auto &attribute : child->output()) {
        auto children = orders[0]->children(); children[0] = attribute;
        const auto replacement = std::dynamic_pointer_cast<const SortOrder>(orders[0]->with_new_children(std::move(children)));
        if (!replacement) throw std::logic_error("ORDER BY ALL copy lost SortOrder");
        expanded.push_back(replacement);
    }
    return expanded;
}
} // namespace cspark::catalyst
