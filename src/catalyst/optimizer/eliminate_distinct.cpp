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
#include "cspark/catalyst/optimizer/eliminate_distinct.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr EliminateDistinct::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null EliminateDistinct plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::AGGREGATE);
    }, unknown_rule_id, [&](const Ptr &p) -> std::optional<Ptr> {
        const auto aggregate = CurrentAccess::get().cast<const Aggregate>(p);
        if (!aggregate) return {};
        return aggregate->transform_expressions_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::AGGREGATE_EXPRESSION);
        }, unknown_rule_id, [&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
            const auto expression = CurrentAccess::get().cast<const AggregateExpression>(e);
            if (!expression || !expression->is_distinct()) return {};
            const auto function = expression->aggregate_function();
            bool redundant = is_duplicate_agnostic(*function);
            if (!redundant) {
                Expression::Children arguments;
                for (const auto &argument : function->children()) if (!argument->foldable()) arguments.push_back(argument);
                const ExpressionSet argument_set(std::move(arguments));
                for (const auto &key : aggregate->child()->distinct_keys(options_value())) {
                    bool subset = true;
                    for (const auto &part : key.iterator()) if (!argument_set.contains(part)) { subset = false; break; }
                    if (subset) { redundant = true; break; }
                }
            }
            if (!redundant) return {};
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<AggregateExpression>::make(access, function, expression->mode(), false, expression->filter(), expression->result_id()); }();
        });
    });
}
} // namespace cspark::catalyst
