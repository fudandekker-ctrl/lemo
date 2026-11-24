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
#include "cspark/catalyst/optimizer/remove_redundant_aggregates.hpp"
#include "cspark/catalyst/optimizer/eliminate_distinct.hpp"

namespace cspark::catalyst {
bool RemoveRedundantAggregates::is_duplicate_sensitive(const AggregateExpression &aggregate) {
    return !aggregate.is_distinct() && !EliminateDistinct::is_duplicate_agnostic(*aggregate.aggregate_function());
}
bool RemoveRedundantAggregates::is_lower_redundant(const Aggregate &upper, const Aggregate &lower) {
    // Preserve source short circuit order: do not query lower references or
    // global-aggregation facts until duplicate sensitivity has been checked.
    for (const auto &expression : upper.aggregate_expressions())
        if (expression->exists([](const Expression::Ptr &node) {
            const auto aggregate = CurrentAccess::get().cast<const AggregateExpression>(node);
            return aggregate && is_duplicate_sensitive(*aggregate);
        })) return false;
    AttributeSet deterministic_non_aggregate;
    for (const auto &expression : lower.aggregate_expressions())
        if (expression->deterministic() && !AggregateExpression::contains_aggregate(*expression))
            deterministic_non_aggregate = deterministic_non_aggregate.added(expression->to_attribute());
    return upper.references().subset_of(deterministic_non_aggregate) && !lower.grouping_expressions().empty();
}
LogicalPlan::Ptr RemoveRedundantAggregates::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("RemoveRedundantAggregates: null plan");
    auto projection = projection_value();
    projection.empty_to_null_ordering_compatible = false;
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::AGGREGATE);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto upper = CurrentAccess::get().cast<const Aggregate>(node);
        if (!upper) return {};
        if (const auto lower = CurrentAccess::get().cast<const Aggregate>(upper->child()))
            if (is_lower_redundant(*upper, *lower)) {
                Project::ProjectList outputs;
                const auto references = upper->references();
                for (const auto &expression : lower->aggregate_expressions())
                    if (references.contains(*expression)) outputs.push_back(expression);
                return node->with_new_children({[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(outputs), lower->child(), projection); }()});
            }
        if (upper->group_only()) {
            const ExpressionSet grouping(upper->grouping_expressions());
            for (const auto &key : upper->child()->distinct_keys(keys_value()))
                if (key.difference(grouping.iterator()).empty())
                    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, upper->aggregate_expressions(), upper->child(), projection); }();
        }
        return {};
    });
}
} // namespace cspark::catalyst
