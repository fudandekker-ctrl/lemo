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
#include "cspark/catalyst/analysis/update_outer_references.hpp"
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr UpdateOuterReferences::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null outer reference update plan");
    return plan->resolve_operators_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::PLAN_EXPRESSION) && bits.contains_pattern(TreePattern::FILTER) &&
            bits.contains_pattern(TreePattern::AGGREGATE);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto filter = CurrentAccess::get().cast<const Filter>(node);
        if (!filter || !filter->resolved()) return {};
        const auto aggregate = CurrentAccess::get().cast<const Aggregate>(filter->child());
        if (!aggregate) return {};
        std::vector<PlanningBorrow<const Alias>> aliases;
        for (const auto &output : aggregate->aggregate_expressions()) {
            if (const auto alias = CurrentAccess::get().cast<const Alias>(output)) aliases.push_back(alias);
        }
        return filter->transform_expressions_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::PLAN_EXPRESSION);
        }, rule_id(), [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto subquery = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(expression);
            if (!subquery || subquery->children().empty()) return {};
            const auto updated = subquery->plan()->resolve_expressions([&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
                if (!e->tree_pattern_bits().contains_pattern(TreePattern::OUTER_REFERENCE)) return {};
                const auto stripped = SubExprUtils::strip_outer_reference(*e);
                for (const auto &alias : aliases) {
                    if (alias->child()->semantic_equals(*stripped)) return [&] { auto access = CurrentAccess::get(); return NodeFactory<OuterReference>::make(access, alias->to_attribute()); }();
                }
                return {};
            });
            return subquery->with_new_plan(updated);
        });
    });
}
} // namespace cspark::catalyst
