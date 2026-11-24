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
#include "cspark/catalyst/analysis/resolve_ordinal_in_order_by_and_group_by.hpp"
#include "cspark/catalyst/analysis/unresolved_ordinal.hpp"
#include "cspark/catalyst/analysis/unresolved_pipe_aggregate_ordinal.hpp"
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/grouping.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
namespace {
bool contain_unresolved_ordinal(const Expression::Ptr &expression) {
    if (CurrentAccess::get().cast<const UnresolvedOrdinal>(expression)) return true;
    if (const auto grouping = CurrentAccess::get().cast<const BaseGroupingSets>(expression))
        return [&] { const auto planning_range_0 = grouping->children().to_vector(); return std::any_of(planning_range_0.begin(), planning_range_0.end(), contain_unresolved_ordinal); }();
    return false;
}
bool contain_unresolved_pipe_aggregate_ordinal(const Expression::Ptr &expression) {
    const auto alias = CurrentAccess::get().cast<const UnresolvedAlias>(expression);
    return alias && CurrentAccess::get().cast<const UnresolvedPipeAggregateOrdinal>(alias->child());
}
LogicalPlan::Named resolve_pipe_aggregate_expression_ordinal(const LogicalPlan::Named &expression,
                                                           const LogicalPlan::Attributes &inputs) {
    if (const auto alias = CurrentAccess::get().cast<const UnresolvedAlias>(expression)) {
        if (const auto ordinal = CurrentAccess::get().cast<const UnresolvedPipeAggregateOrdinal>(alias->child())) {
            // Scala indexed access throws on invalid pipe markers; do not allow C++ signed overflow.
            if (ordinal->ordinal() <= 0) throw std::out_of_range("pipe aggregate ordinal");
            return inputs.at(static_cast<size_t>(ordinal->ordinal()) - 1);
        }
    }
    return expression;
}
}
Expression::Ptr ResolveOrdinalInOrderByAndGroupBy::resolve_group_by_expression_ordinal(
        const Expression::Ptr &expression, const LogicalPlan::Expressions &aggregates) {
    const auto ordinal = CurrentAccess::get().cast<const UnresolvedOrdinal>(expression);
    if (!ordinal) {
        if (const auto grouping = CurrentAccess::get().cast<const BaseGroupingSets>(expression)) {
            const auto children_view = grouping->children();
            Expression::Children children(children_view.begin(), children_view.end());
            for (auto &child : children) child = resolve_group_by_expression_ordinal(child, aggregates);
            return grouping->with_new_children(std::move(children));
        }
        return expression;
    }
    return CurrentOrigin::with_origin(ordinal->origin(), [&]() -> Expression::Ptr {
        const auto index = ordinal->ordinal();
        if (index <= 0 || static_cast<size_t>(index) > aggregates.size()) {
            throw QueryCompilationErrors::group_by_position_range_error(index, aggregates.size());
        }
        const auto &selected = aggregates[static_cast<size_t>(index) - 1];
        if (selected->exists([](const Expression::Ptr &node) {
            return bool(CurrentAccess::get().cast<const AggregateExpression>(node));
        })) throw QueryCompilationErrors::group_by_position_refers_to_aggregate_function_error(index, *selected);
        // Preserve the position for repeated analysis of SELECT 100 AS a GROUP BY 1.
        if (IntegerLiteral::unapply(*trim_aliases(selected))) {
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(index)); }();
        }
        return selected;
    });
}
LogicalPlan::Ptr ResolveOrdinalInOrderByAndGroupBy::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ordinal resolution plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::UNRESOLVED_ORDINAL);
    }, rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
        if (!node->children_resolved()) return {};
        if (const auto sort = CurrentAccess::get().cast<const Sort>(node)) {
            auto orders = sort->order();
            bool found = false;
            const auto output = sort->child()->output();
            for (auto &order : orders) {
                if (const auto ordinal = CurrentAccess::get().cast<const UnresolvedOrdinal>(order->child())) {
                    const auto index = ordinal->ordinal();
                    if (index <= 0 || static_cast<size_t>(index) > output.size()) {
                        throw QueryCompilationErrors::order_by_position_range_error(index, output.size(), order->origin());
                    }
                    // Fresh SortOrder: source clears sameOrderExpressions; old native proof is invalid.
                    order = [&] { auto access = CurrentAccess::get(); return NodeFactory<SortOrder>::make(access, output[static_cast<size_t>(index) - 1], order->direction(), order->null_ordering()); }();
                    found = true;
                }
            }
            if (found) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Sort>::make(access, orders, sort->global(), sort->child(), sort->hint()); }();
        } else if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(node)) {
            for (const auto &expression : aggregate->aggregate_expressions()) {
                if (!contain_unresolved_pipe_aggregate_ordinal(expression) && !expression->resolved()) return {};
            }
            const auto &groups = aggregate->grouping_expressions();
            if (!std::any_of(groups.begin(), groups.end(), contain_unresolved_ordinal)) return {};
            auto expressions = aggregate->aggregate_expressions();
            const auto inputs = aggregate->child()->output();
            for (auto &expression : expressions) expression = resolve_pipe_aggregate_expression_ordinal(expression, inputs);
            LogicalPlan::Expressions selected(expressions.begin(), expressions.end());
            auto resolved_groups = groups;
            for (auto &group : resolved_groups) group = resolve_group_by_expression_ordinal(group, selected);
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, resolved_groups, expressions, aggregate->child(), aggregate->hint()); }();
        }
        return {};
    });
}
} // namespace cspark::catalyst
