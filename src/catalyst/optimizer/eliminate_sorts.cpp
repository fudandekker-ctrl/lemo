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
#include "cspark/catalyst/optimizer/eliminate_sorts.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/nondeterministic.hpp"
#include "cspark/catalyst/expressions/apply_function_expression.hpp"
#include <algorithm>

namespace cspark::catalyst {
bool EliminateSorts::can_eliminate_sort(const Ptr &plan) {
    if (const auto project = std::dynamic_pointer_cast<const Project>(plan))
        return std::all_of(project->project_list().begin(), project->project_list().end(),
            [](const auto &e) { return e->deterministic(); });
    if (const auto filter = std::dynamic_pointer_cast<const Filter>(plan)) return filter->condition()->deterministic();
    return dynamic_cast<const LocalLimit *>(plan.get()) != nullptr;
}
bool EliminateSorts::can_eliminate_global_sort(const Ptr &plan) {
    if (const auto repartition = std::dynamic_pointer_cast<const RepartitionByExpression>(plan))
        return std::all_of(repartition->partition_expressions().begin(), repartition->partition_expressions().end(),
            [](const auto &e) { return e->deterministic(); });
    if (const auto rebalance = std::dynamic_pointer_cast<const RebalancePartitions>(plan))
        return std::all_of(rebalance->partition_expressions().begin(), rebalance->partition_expressions().end(),
            [](const auto &e) { return e->deterministic(); });
    return dynamic_cast<const Repartition *>(plan.get()) != nullptr;
}
LogicalPlan::Ptr EliminateSorts::recursive_remove_sort(const Ptr &plan, bool can_remove_global_sort) {
    if (!plan->tree_pattern_bits().contains_pattern(TreePattern::SORT)) return plan;
    if (const auto sort = std::dynamic_pointer_cast<const Sort>(plan)) {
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
bool EliminateSorts::order_irrelevant_expression(const Expression::Ptr &expression) {
    if (dynamic_cast<const AttributeReference *>(expression.get())) return true;
    if (const auto aggregate = std::dynamic_pointer_cast<const AggregateExpression>(expression))
        return aggregate->aggregate_function()->sort_order_irrelevant();
    if (dynamic_cast<const UserDefinedExpression *>(expression.get())) return false;
    // Native generic calls do not yet distinguish all source UDF/builtin
    // expression families. Unknown calls retain sorting, never gain a proof by name.
    if (dynamic_cast<const ApplyFunctionExpression *>(expression.get())) return false;
    return std::all_of(expression->children().begin(), expression->children().end(),
        [](const auto &child) { return order_irrelevant_expression(child); });
}
LogicalPlan::Ptr EliminateSorts::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null EliminateSorts plan");
    // Source uses bottom-up traversal and the default UnknownRuleId.
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::SORT);
    }, unknown_rule_id, [](const Ptr &node) -> std::optional<Ptr> {
        if (const auto sort = std::dynamic_pointer_cast<const Sort>(node)) {
            const bool foldable = std::any_of(sort->order().begin(), sort->order().end(),
                [](const auto &order) { return order->child()->foldable(); });
            if (sort->order().empty() || foldable) {
                SortOrder::Ordering remaining;
                for (const auto &order : sort->order()) if (!order->child()->foldable()) remaining.push_back(order);
                if (remaining.empty()) return sort->child();
                return std::make_shared<Sort>(std::move(remaining), sort->global(), sort->child(), sort->hint());
            }
            return sort->with_new_children({recursive_remove_sort(sort->child(), sort->global())});
        }
        if (const auto join = std::dynamic_pointer_cast<const Join>(node)) {
            if (!join->condition() || (*join->condition())->deterministic())
                return join->with_new_children({recursive_remove_sort(join->left(), true), recursive_remove_sort(join->right(), true)});
        }
        if (const auto aggregate = std::dynamic_pointer_cast<const Aggregate>(node)) {
            if (std::all_of(aggregate->aggregate_expressions().begin(), aggregate->aggregate_expressions().end(),
                    [](const auto &e) { return order_irrelevant_expression(e); }))
                return aggregate->with_new_children({recursive_remove_sort(aggregate->child(), true)});
        }
        return {};
    });
}
} // namespace cspark::catalyst
