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
    const auto literal = CurrentAccess::get().cast<const Literal>(expression);
    if (literal) return literal->data_type().id() == duckdb::LogicalTypeId::INTEGER;
    if (const auto grouping = CurrentAccess::get().cast<const BaseGroupingSets>(expression)) {
        return [&] { const auto planning_range_0 = grouping->children().to_vector(); return std::any_of(planning_range_0.begin(), planning_range_0.end(), contains_int_literal); }();
    }
    return false;
}
std::optional<int32_t> ordinal(const Expression::Ptr &expression) { return IntegerLiteral::unapply(*expression); }
Expression::Ptr substitute(const Expression::Ptr &expression) {
    const auto index = ordinal(expression);
    if (!index) return expression;
    return CurrentOrigin::with_origin(expression->origin(), [&]() -> Expression::Ptr { return [&] { auto access = CurrentAccess::get(); return NodeFactory<UnresolvedOrdinal>::make(access, *index); }(); });
}
}
LogicalPlan::Ptr SubstituteUnresolvedOrdinals::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null SubstituteUnresolvedOrdinals plan");
    return plan->resolve_operators_down_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::LITERAL) && bits.contains_any_pattern({TreePattern::AGGREGATE, TreePattern::SORT});
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto sort = CurrentAccess::get().cast<const Sort>(node)) {
            if (!settings_value().order_by_ordinal || ![&] { const auto planning_range_0 = sort->order(); return std::any_of(planning_range_0.begin(), planning_range_0.end(), [](const auto &o) { return contains_int_literal(o->child()); }); }()) return {};
            auto orders = sort->order();
            for (auto &order : orders) {
                auto child = substitute(order->child());
                if (child != order->child()) order = CurrentOrigin::with_origin(order->origin(), [&] {
                    // Source SortOrder.copy has no native binding proof. The old
                    // proof cannot describe an unresolved replacement key.
                    return [&] { auto access = CurrentAccess::get(); return NodeFactory<SortOrder>::make(access, child, order->direction(), order->null_ordering(), order->same_order_expressions()); }();
                });
            }
            return CurrentOrigin::with_origin(sort->origin(), [&]() -> Ptr { return [&] { auto access = CurrentAccess::get(); return NodeFactory<Sort>::make(access, orders, sort->global(), sort->child(), sort->hint()); }(); });
        }
        if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(node)) {
            if (!settings_value().group_by_ordinal || ![&] { const auto planning_range_0 = aggregate->grouping_expressions(); return std::any_of(planning_range_0.begin(), planning_range_0.end(),
                [](const auto &e) { return contains_int_literal(e); }); }()) return {};
            auto groups = aggregate->grouping_expressions();
            for (auto &group : groups) {
                if (const auto grouping = CurrentAccess::get().cast<const BaseGroupingSets>(group)) {
                    const auto children_view = grouping->children(); Expression::Children children(children_view.begin(), children_view.end()); for (auto &child : children) child = substitute(child);
                    group = CurrentOrigin::with_origin(grouping->origin(), [&] { return grouping->with_new_children(children); });
                } else group = substitute(group);
            }
            return CurrentOrigin::with_origin(aggregate->origin(), [&]() -> Ptr {
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, groups, aggregate->aggregate_expressions(), aggregate->child(), aggregate->hint()); }();
            });
        }
        return {};
    });
}
} // namespace cspark::catalyst
