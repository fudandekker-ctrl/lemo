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
#include "cspark/catalyst/optimizer/optimize_join_condition.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"

namespace cspark::catalyst {
namespace {
using Expr = Expression::Ptr;
const EqualTo *matched_equality(const Expr &expression) {
    const auto *either = dynamic_cast<const Or *>(expression.get());
    if (!either) return nullptr;
    const auto *equal = dynamic_cast<const EqualTo *>(either->left().get());
    const auto *both = dynamic_cast<const And *>(either->right().get());
    if (!equal || !both) {
        both = dynamic_cast<const And *>(either->left().get());
        equal = dynamic_cast<const EqualTo *>(either->right().get());
    }
    if (!equal || !both) return nullptr;
    const auto *first = dynamic_cast<const IsNull *>(both->left().get());
    const auto *second = dynamic_cast<const IsNull *>(both->right().get());
    if (!first || !second) return nullptr;
    const auto &l = equal->left();
    const auto &r = equal->right();
    return ((l->semantic_equals(*first->child()) && r->semantic_equals(*second->child())) ||
        (l->semantic_equals(*second->child()) && r->semantic_equals(*first->child()))) ? equal : nullptr;
}
// No mutation or native binding until every target in this condition qualifies.
// TRUE acceptance is monotone through positive AND/OR in Kleene logic. Requiring
// deterministic, nonthrowing evaluation also protects changed short-circuiting.
bool qualify(const Expr &expression, bool positive) {
    if (!expression->tree_pattern_bits().contains_pattern(TreePattern::OR)) return false;
    bool found = matched_equality(expression) != nullptr;
    if (found && !positive)
        throw UnsupportedOptimizerPath("OptimizeJoinCondition: target under unqualified ancestor context");
    const bool children_positive = positive &&
        (dynamic_cast<const And *>(expression.get()) || dynamic_cast<const Or *>(expression.get()));
    for (const auto &child : expression->children()) {
        // Do not short-circuit: a later forbidden target must still be rejected.
        const bool child_found = qualify(child, children_positive);
        found = child_found || found;
    }
    return found;
}
}
LogicalPlan::Ptr OptimizeJoinCondition::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("OptimizeJoinCondition: null plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::JOIN);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto *join = dynamic_cast<const Join *>(node.get());
        if (!join || !join->condition()) return {};
        const auto &condition = *join->condition();
        if (!qualify(condition, true)) return {};
        if (!condition->resolved() || !condition->deterministic() || condition->throwable())
            throw UnsupportedOptimizerPath("OptimizeJoinCondition: target requires resolved deterministic nonthrowing condition");
        if (!equality_) throw UnsupportedOptimizerPath("OptimizeJoinCondition: native null-safe equality binding unavailable");
        return node->transform_expressions_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::OR);
        }, rule_id(), [&](const Expr &expression) -> std::optional<Expr> {
            const auto *equal = matched_equality(expression);
            if (!equal) return {};
            auto result = equality_(equal->left(), equal->right());
            if (!result || result->left() != equal->left() || result->right() != equal->right() ||
                !result->binding_matches_input() || !result->resolved() ||
                !result->deterministic() || result->throwable())
                throw UnsupportedOptimizerPath("OptimizeJoinCondition: invalid native null-safe equality binding");
            return result;
        });
    });
}
} // namespace cspark::catalyst
