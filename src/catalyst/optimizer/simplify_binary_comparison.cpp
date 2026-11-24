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
#include "cspark/catalyst/optimizer/simplify_binary_comparison.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
namespace cspark::catalyst {
namespace {
std::optional<bool> boolean_literal(const Expression::Ptr &expression) {
    const auto *literal = dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (!literal || literal->data_type() != duckdb::LogicalType::BOOLEAN || literal->value().IsNull()) return {};
    return literal->value().GetValue<bool>();
}
bool native_domain(const BinaryComparison &comparison) {
    if (!comparison.binding_matches_input()) return false;
    const auto binding = *comparison.native_binding();
    return binding.consistent && !binding.volatile_expression && !binding.can_throw;
}
}
LogicalPlan::Ptr SimplifyBinaryComparison::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null SimplifyBinaryComparison plan");
    const auto has_comparison = [](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::BINARY_COMPARISON); };
    return plan->transform_with_pruning(has_comparison, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        std::optional<ExpressionSet> not_null;
        const auto not_null_expressions = [&]() -> const ExpressionSet & {
            if (!not_null) {
                Expression::Children expressions;
                if (const auto *filter = dynamic_cast<const Filter *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
                    for (const auto &part : split_conjunctive_predicates(filter->condition()))
                        if (const auto *check = dynamic_cast<const IsNotNull *>([&] { const auto planning_checked_borrow = part; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) expressions.push_back(check->child());
                not_null.emplace(std::move(expressions));
            }
            return *not_null;
        };
        // Source expression traversal uses the unknown ID, unlike the outer plan traversal.
        return node->transform_expressions_up_with_pruning(has_comparison, unknown_rule_id, [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto *comparison = dynamic_cast<const BinaryComparison *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
            if (!comparison || !native_domain(*comparison)) return {};
            const auto &left = comparison->left(), &right = comparison->right();
            const bool same = left->semantic_equals(*right);
            // Native eager errors must not disappear when both operands are discarded.
            const bool discardable = !left->throwable() && !right->throwable();
            if (dynamic_cast<const EqualNullSafe *>(comparison) && same && discardable) return Literal::true_literal();
            const bool equality = dynamic_cast<const EqualTo *>(comparison) != nullptr;
            if (same && discardable && ((!left->nullable() && !right->nullable()) || not_null_expressions().contains(left))) {
                if (equality || dynamic_cast<const GreaterThanOrEqual *>(comparison) || dynamic_cast<const LessThanOrEqual *>(comparison)) return Literal::true_literal();
                if (dynamic_cast<const GreaterThan *>(comparison) || dynamic_cast<const LessThan *>(comparison)) return Literal::false_literal();
            }
            // Match source literal-side order; NULL and nullable <=> are not ordinary equality.
            const auto right_literal = boolean_literal(right), left_literal = boolean_literal(left);
            if (equality) {
                if (right_literal && *right_literal) return left;
                if (left_literal && *left_literal) return right;
                if (right_literal && !*right_literal) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, left); }();
                if (left_literal && !*left_literal) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, right); }();
            }
            if (dynamic_cast<const EqualNullSafe *>(comparison)) {
                if (right_literal && *right_literal && !left->nullable()) return left;
                if (left_literal && *left_literal && !right->nullable()) return right;
                if (right_literal && !*right_literal && !left->nullable()) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, left); }();
                if (left_literal && !*left_literal && !right->nullable()) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, right); }();
            }
            return {};
        });
    });
}
} // namespace cspark::catalyst
