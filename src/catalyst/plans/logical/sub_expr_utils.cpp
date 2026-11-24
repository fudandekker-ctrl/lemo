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
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
namespace cspark::catalyst {
Expression::Children SubExprUtils::get_correlated_predicates(const LogicalPlan &plan) {
    Expression::Children result;
    plan.foreach([&](const LogicalPlan::Ptr &p) {
        if (const auto filter = CurrentAccess::get().cast<const Filter>(p)) {
            for (const auto &predicate : PredicateHelper::split_conjunctive_predicates(filter->condition())) {
                if (contains_outer(*predicate)) result.push_back(strip_outer_reference(*predicate));
            }
        }
    });
    return result;
}
namespace {
Expression::Ptr equivalent_to_outer(const Expression::Ptr &expression, bool allow_constants) {
    const auto equal = CurrentAccess::get().cast<const EqualTo>(expression);
    if (!equal) return {};
    const auto has_attribute = [](const auto &e) {
        return e->exists([](const auto &node) { return bool(CurrentAccess::get().cast<const Attribute>(node)); });
    };
    // Source matches EqualTo, not Equality: null-safe equality is not added.
    if ((allow_constants || SubExprUtils::contains_outer(*equal->right())) && !has_attribute(equal->right())) return equal->left();
    if ((allow_constants || SubExprUtils::contains_outer(*equal->left())) && !has_attribute(equal->left())) return equal->right();
    return {};
}
}
ExpressionSet SubExprUtils::get_correlated_equivalent_inner_expressions(const LogicalPlan &plan, bool allow_constants) {
    const auto children = [&](const LogicalPlan &node) {
        ExpressionSet result;
        for (const auto &child : node.children()) result = result.concat(get_correlated_equivalent_inner_expressions(*child, allow_constants).iterator());
        return result;
    };
    if (const auto *filter = dynamic_cast<const Filter *>(&plan)) {
        Expression::Children equivalents;
        for (const auto &predicate : PredicateHelper::split_conjunctive_predicates(filter->condition())) {
            if (!allow_constants && !contains_outer(*predicate)) continue;
            if (auto expression = equivalent_to_outer(predicate, allow_constants)) equivalents.push_back(expression);
        }
        return ExpressionSet(std::move(equivalents)).concat(get_correlated_equivalent_inner_expressions(*filter->child(), allow_constants).iterator());
    }
    if (const auto *join = dynamic_cast<const Join *>(&plan)) {
        const auto &type = join->join_type();
        if (CurrentAccess::get().cast<const InnerLike>(type)) return children(plan);
        if (CurrentAccess::get().cast<const LeftOuter>(type) || CurrentAccess::get().cast<const LeftSemi>(type) || CurrentAccess::get().cast<const LeftAnti>(type)) {
            return get_correlated_equivalent_inner_expressions(*join->left(), allow_constants);
        }
        if (CurrentAccess::get().cast<const RightOuter>(type)) return get_correlated_equivalent_inner_expressions(*join->right(), allow_constants);
        return {};
    }
    if (dynamic_cast<const Union *>(&plan)) return {};
    if (const auto *except = dynamic_cast<const Except *>(&plan)) return get_correlated_equivalent_inner_expressions(*except->left(), allow_constants);
    if (dynamic_cast<const Aggregate *>(&plan) || dynamic_cast<const Distinct *>(&plan) ||
        dynamic_cast<const Intersect *>(&plan) || dynamic_cast<const GlobalLimit *>(&plan) ||
        dynamic_cast<const LocalLimit *>(&plan) || dynamic_cast<const Offset *>(&plan) ||
        dynamic_cast<const Project *>(&plan) || dynamic_cast<const Repartition *>(&plan) ||
        dynamic_cast<const RepartitionByExpression *>(&plan) || dynamic_cast<const RebalancePartitions *>(&plan) ||
        dynamic_cast<const Sample *>(&plan) || dynamic_cast<const Sort *>(&plan) ||
        dynamic_cast<const Window *>(&plan) || dynamic_cast<const Tail *>(&plan) ||
        dynamic_cast<const WithCTE *>(&plan) || dynamic_cast<const SubqueryAlias *>(&plan)) return children(plan);
    // Range has no C++ node yet; all unlisted operators are source barriers.
    return {};
}
ExpressionSet SubExprUtils::non_equivalent_groupby_cols(const LogicalPlan &query, const Aggregate &aggregate, bool allow_constants) {
    const auto equivalent = get_correlated_equivalent_inner_expressions(query, allow_constants);
    Expression::Children groups;
    for (const auto &expression : aggregate.grouping_expressions()) {
        if (!CurrentAccess::get().cast<const OuterReference>(expression) && !expression->references().empty()) groups.push_back(expression);
    }
    return ExpressionSet(std::move(groups)).difference(equivalent.iterator());
}
} // namespace cspark::catalyst
