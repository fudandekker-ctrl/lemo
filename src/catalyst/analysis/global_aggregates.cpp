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
#include "cspark/catalyst/analysis/global_aggregates.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <unordered_set>
namespace cspark::catalyst {
bool GlobalAggregates::contains_aggregates(const Expression::Children &expressions) {
    // Spark uses Set[Expression], not semantic/canonicalized equality.
    std::unordered_set<Expression::Ptr, ExpressionHash, StructuralExpressionEquals> windowed;
    for (const auto &expression : expressions) {
        expression->foreach([&](const Expression::Ptr &node) {
            Expression::Ptr function;
            if (const auto window = CurrentAccess::get().cast<const WindowExpression>(node)) {
                function = window->window_function();
            } else if (const auto window = CurrentAccess::get().cast<const UnresolvedWindowExpression>(node)) {
                function = window->child();
            }
            if (CurrentAccess::get().cast<const AggregateExpression>(function)) windowed.insert(function);
        });
    }
    for (const auto &expression : expressions) {
        if (expression->exists([&](const Expression::Ptr &node) {
            return CurrentAccess::get().cast<const AggregateExpression>(node) && windowed.count(node) == 0;
        })) return true;
    }
    return false;
}
LogicalPlan::Ptr GlobalAggregates::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null global aggregate plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return (bits.contains_pattern(TreePattern::AGGREGATE_EXPRESSION) ||
                bits.contains_pattern(TreePattern::PYTHON_UDF)) && bits.contains_pattern(TreePattern::PROJECT);
    }, rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
        const auto project = CurrentAccess::get().cast<const Project>(node);
        if (!project) return {};
        const auto project_list=project->project_list();
        Expression::Children expressions(project_list.begin(),project_list.end());
        if (!contains_aggregates(expressions)) return {};
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, LogicalPlan::Expressions{}, project_list.to_vector(), project->child()); }();
    });
}
} // namespace cspark::catalyst
