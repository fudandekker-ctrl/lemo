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
#include "cspark/catalyst/analysis/substitute_unresolved_ordinals.hpp"
#include "cspark/catalyst/analysis/unresolved_ordinal.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/grouping.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
namespace {
bool contains_int_literal(const Expression::Ptr &expression) {
    const auto *literal = dynamic_cast<const Literal *>(expression.get());
    if (literal) return literal->data_type().id() == duckdb::LogicalTypeId::INTEGER;
    if (const auto grouping = std::dynamic_pointer_cast<const BaseGroupingSets>(expression)) {
        return std::any_of(grouping->children().begin(), grouping->children().end(), contains_int_literal);
    }
    return false;
}
std::optional<int32_t> ordinal(const Expression::Ptr &expression) { return IntegerLiteral::unapply(*expression); }
Expression::Ptr substitute(const Expression::Ptr &expression) {
    const auto index = ordinal(expression);
    if (!index) return expression;
    return CurrentOrigin::with_origin(expression->origin(), [&]() -> Expression::Ptr { return std::make_shared<UnresolvedOrdinal>(*index); });
}
}
LogicalPlan::Ptr SubstituteUnresolvedOrdinals::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null SubstituteUnresolvedOrdinals plan");
    return plan->resolve_operators_down_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::LITERAL) && bits.contains_any_pattern({TreePattern::AGGREGATE, TreePattern::SORT});
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto *sort = dynamic_cast<const Sort *>(node.get())) {
            if (!settings_value().order_by_ordinal || !std::any_of(sort->order().begin(), sort->order().end(), [](const auto &o) { return contains_int_literal(o->child()); })) return {};
            auto orders = sort->order();
            for (auto &order : orders) {
                auto child = substitute(order->child());
                if (child != order->child()) order = CurrentOrigin::with_origin(order->origin(), [&] {
                    // Source SortOrder.copy has no native binding proof. The old
                    // proof cannot describe an unresolved replacement key.
                    return std::make_shared<SortOrder>(child, order->direction(), order->null_ordering(), order->same_order_expressions());
                });
            }
            return CurrentOrigin::with_origin(sort->origin(), [&]() -> Ptr { return std::make_shared<Sort>(orders, sort->global(), sort->child(), sort->hint()); });
        }
        if (const auto *aggregate = dynamic_cast<const Aggregate *>(node.get())) {
            if (!settings_value().group_by_ordinal || !std::any_of(aggregate->grouping_expressions().begin(), aggregate->grouping_expressions().end(),
                [](const auto &e) { return contains_int_literal(e); })) return {};
            auto groups = aggregate->grouping_expressions();
            for (auto &group : groups) {
                if (const auto grouping = std::dynamic_pointer_cast<const BaseGroupingSets>(group)) {
                    auto children = grouping->children(); for (auto &child : children) child = substitute(child);
                    group = CurrentOrigin::with_origin(grouping->origin(), [&] { return grouping->with_new_children(children); });
                } else group = substitute(group);
            }
            return CurrentOrigin::with_origin(aggregate->origin(), [&]() -> Ptr {
                return std::make_shared<Aggregate>(groups, aggregate->aggregate_expressions(), aggregate->child(), aggregate->hint());
            });
        }
        return {};
    });
}
} // namespace cspark::catalyst
