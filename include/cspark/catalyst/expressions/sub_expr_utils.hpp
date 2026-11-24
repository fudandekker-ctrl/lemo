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
#pragma once
#include "cspark/catalyst/expressions/named_expression.hpp"
#include <type_traits>
#include "cspark/catalyst/expressions/expression_set.hpp"

namespace cspark::catalyst {
// The expression/plan overloads deliberately use ordinary children, matching
// SubExprUtils. Entering a subquery plan requires an explicit caller decision.
class LogicalPlan;
class Aggregate;
class SubExprUtils {
public:
    // Plan-aware source helpers are implemented by cspark_catalyst_plans.
    static Expression::Children get_correlated_predicates(const LogicalPlan &);
    static ExpressionSet get_correlated_equivalent_inner_expressions(const LogicalPlan &, bool allow_constants = true);
    static ExpressionSet non_equivalent_groupby_cols(const LogicalPlan &, const Aggregate &, bool allow_constants = true);
    static bool contains_outer(const Expression &expression) {
        return expression.exists([](const Expression::Ptr &e) {
            return dynamic_cast<const OuterReference *>(e.operator->()) != nullptr;
        });
    }
    static Expression::Ptr strip_outer_reference(const Expression &expression) {
        return expression.transform(strip_rule);
    }
    static Expression::Children strip_outer_references(const Expression::Children &expressions) {
        Expression::Children result;
        result.reserve(expressions.size());
        for (const auto &expression : expressions) result.push_back(strip_outer_reference(*expression));
        return result;
    }
    template<class PlanType> static typename PlanType::Ptr strip_outer_references(const PlanType &plan) {
        return plan.transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::OUTER_REFERENCE);
        },unknown_rule_id,strip_rule);
    }
    static Expression::Children get_outer_references(const Expression &);
    template<class PlanType, std::enable_if_t<!std::is_base_of_v<Expression, PlanType>, int> = 0>
    static Expression::Children get_outer_references(const PlanType &plan) {
        Expression::Children result;
        plan.foreach([&](const typename PlanType::Ptr &node) {
            for (const auto &expression : node->expressions()) {
                auto references = get_outer_references(*expression);
                result.insert(result.end(), references.begin(), references.end());
            }
        });
        return result;
    }
    static Expression::Ptr wrap_outer_reference(const Expression &expression) {
        return expression.transform([](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
            auto access = execution::CurrentAccess::get();
            if (auto attribute = access.cast<const Attribute>(e)) {
                return NodeFactory<OuterReference>::make(access, std::move(attribute));
            }
            return {};
        });
    }
    template<class PlanType> static bool has_outer_references(const PlanType &plan) {
        return plan.exists([](const typename PlanType::Ptr &p) {
            const auto expressions = p->expressions();
            return std::any_of(expressions.begin(), expressions.end(),[](const Expression::Ptr &e) {
                return contains_outer(*e);
            });
        });
    }
private:
    static std::optional<Expression::Ptr> strip_rule(const Expression::Ptr &expression) {
        if (const auto *outer = dynamic_cast<const OuterReference *>(expression.operator->())) return outer->expression();
        return {};
    }
};
} // namespace cspark::catalyst
