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
#include "lemo/catalyst/optimizer/eliminate_sorts.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/nondeterministic.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include <algorithm>

namespace lemo::catalyst {
bool EliminateSorts::can_eliminate_sort(const Ptr &plan) {
    if (const auto project = CurrentAccess::get().cast<const Project>(plan))
        return [&] { const auto planning_range_0 = project->project_list(); return std::all_of(planning_range_0.begin(), planning_range_0.end(),
            [](const auto &e) { return e->deterministic(); }); }();
    if (const auto filter = CurrentAccess::get().cast<const Filter>(plan)) return filter->condition()->deterministic();
    return dynamic_cast<const LocalLimit *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) != nullptr;
}
bool EliminateSorts::can_eliminate_global_sort(const Ptr &plan) {
    if (const auto repartition = CurrentAccess::get().cast<const RepartitionByExpression>(plan))
        return [&] { const auto planning_range_0 = repartition->partition_expressions(); return std::all_of(planning_range_0.begin(), planning_range_0.end(),
            [](const auto &e) { return e->deterministic(); }); }();
    if (const auto rebalance = CurrentAccess::get().cast<const RebalancePartitions>(plan))
        return [&] { const auto planning_range_0 = rebalance->partition_expressions(); return std::all_of(planning_range_0.begin(), planning_range_0.end(),
            [](const auto &e) { return e->deterministic(); }); }();
    return dynamic_cast<const Repartition *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) != nullptr;
}
LogicalPlan::Ptr EliminateSorts::recursive_remove_sort(const Ptr &plan, bool can_remove_global_sort) {
    if (!plan->tree_pattern_bits().contains_pattern(TreePattern::SORT)) return plan;
    if (const auto sort = CurrentAccess::get().cast<const Sort>(plan)) {
        if (can_remove_global_sort || !sort->global()) return recursive_remove_sort(sort->child(), can_remove_global_sort);
    }
    if (can_eliminate_sort(plan)) return plan->map_children([&](const auto &child) {
        return recursive_remove_sort(child, can_remove_global_sort);
    });
    if (can_eliminate_global_sort(plan)) return plan->map_children([](const auto &child) {
        return recursive_remove_sort(child, true);
    });
    return plan;
}
bool EliminateSorts::order_irrelevant_expression(const Expression::Ptr &expression, std::optional<int64_t> maximum_rows) {
    if (dynamic_cast<const AttributeReference *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return true;
    if (const auto aggregate = CurrentAccess::get().cast<const AggregateExpression>(expression))
        return aggregate->aggregate_function()->sort_order_irrelevant(maximum_rows);
    if (dynamic_cast<const UserDefinedExpression *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return false;
    // Native generic calls do not yet distinguish all source UDF/builtin
    // expression families. Unknown calls retain sorting, never gain a proof by name.
    if (dynamic_cast<const ApplyFunctionExpression *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return false;
    return [&] { const auto planning_range_0 = expression->children().to_vector(); return std::all_of(planning_range_0.begin(), planning_range_0.end(),
        [&](const auto &child) { return order_irrelevant_expression(child, maximum_rows); }); }();
}
LogicalPlan::Ptr EliminateSorts::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null EliminateSorts plan");
    // Source uses bottom-up traversal and the default UnknownRuleId.
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::SORT);
    }, unknown_rule_id, [](const Ptr &node) -> std::optional<Ptr> {
        if (const auto sort = CurrentAccess::get().cast<const Sort>(node)) {
            const bool foldable = [&] { const auto planning_range_0 = sort->order(); return std::any_of(planning_range_0.begin(), planning_range_0.end(),
                [](const auto &order) { return order->child()->foldable(); }); }();
            if (sort->order().empty() || foldable) {
                SortOrder::Ordering remaining;
                for (const auto &order : sort->order()) if (!order->child()->foldable()) remaining.push_back(order);
                if (remaining.empty()) return sort->child();
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<Sort>::make(access, std::move(remaining), sort->global(), sort->child(), sort->hint()); }();
            }
            return sort->with_new_children({recursive_remove_sort(sort->child(), sort->global())});
        }
        if (const auto join = CurrentAccess::get().cast<const Join>(node)) {
            if (!join->condition() || (*join->condition())->deterministic())
                return join->with_new_children({recursive_remove_sort(join->left(), true), recursive_remove_sort(join->right(), true)});
        }
        if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(node)) {
            if ([&] { const auto planning_range_0 = aggregate->aggregate_expressions(); return std::all_of(planning_range_0.begin(), planning_range_0.end(),
                    [&](const auto &e) { return order_irrelevant_expression(e, aggregate->child()->max_rows()); }); }())
                return aggregate->with_new_children({recursive_remove_sort(aggregate->child(), true)});
        }
        return {};
    });
}
} // namespace lemo::catalyst
