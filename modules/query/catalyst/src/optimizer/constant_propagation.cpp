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
#include "lemo/catalyst/optimizer/constant_propagation.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"

namespace lemo::catalyst {
namespace {
bool has_constants(const TreePatternBits &bits) {
    return bits.contains_pattern(TreePattern::LITERAL) &&
        bits.contains_pattern(TreePattern::BINARY_COMPARISON);
}
}
Expression::Ptr ConstantPropagation::replace_constants(const Expression::Ptr &condition, const Mapping &mappings) {
    const auto entries = mappings.iterator();
    return condition->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::BINARY_COMPARISON);
    }, unknown_rule_id, [&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
        if (!dynamic_cast<const BinaryComparison *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return {};
        // Source uses ordinary structural equality, not semantic equality, for
        // its set of retained witness predicates (only the rightmost survives).
        for (const auto &entry : entries) if (node->fast_equals(*entry.second.second)) return {};
        return node->transform([&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto attribute = CurrentAccess::get().cast<const AttributeReference>(expression);
            if (!attribute) return {};
            const auto value = mappings.get(*attribute);
            if (value && static_cast<const BinaryComparison &>(*value->second).supports_constraint_substitution())
                return value->first;
            return {};
        });
    });
}
ConstantPropagation::Traversal ConstantPropagation::traverse(
    const Expression::Ptr &condition, bool replace_children, bool null_is_false) {
    if (!has_constants(condition->tree_pattern_bits())) return {};
    if (dynamic_cast<const EqualTo *>([&] { const auto planning_checked_borrow = condition; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const EqualNullSafe *>([&] { const auto planning_checked_borrow = condition; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        const auto &comparison = static_cast<const BinaryComparison &>(*condition);
        auto attribute = CurrentAccess::get().cast<const AttributeReference>(comparison.left());
        auto literal = CurrentAccess::get().cast<const Literal>(comparison.right());
        if (!attribute || !literal) {
            attribute = CurrentAccess::get().cast<const AttributeReference>(comparison.right());
            literal = CurrentAccess::get().cast<const Literal>(comparison.left());
        }
        if (attribute && literal && (!attribute->nullable() || null_is_false)) {
            // Approved qualification: even a nonnullable attribute compared
            // with NULL by ordinary equality yields UNKNOWN. Under NOT its
            // substitution can turn a FALSE sibling into UNKNOWN and lose rows.
            if (!null_is_false && literal->value().IsNull() &&
                dynamic_cast<const EqualTo *>([&] { const auto planning_checked_borrow = condition; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
                throw UnsupportedOptimizerPath("ConstantPropagation: NULL witness under NOT is unqualified");
            if (!comparison.binding_matches_input())
                throw UnsupportedOptimizerPath("ConstantPropagation: native equality binding is unqualified");
            // A valid comparison is retained as a witness. Its native proof
            // determines whether the value can be used at a replacement site.
            return {{}, Mapping({{attribute, {literal, condition}}})};
        }
    }
    if (const auto *both = dynamic_cast<const And *>([&] { const auto planning_checked_borrow = condition; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        auto left = traverse(both->left(), false, null_is_false);
        auto right = traverse(both->right(), false, null_is_false);
        auto mappings = left.second.concat(right.second); // AttributeMap ++: right wins by ExprId.
        auto l = left.first.value_or(both->left()), r = right.first.value_or(both->right());
        if (mappings.size() && replace_children)
            return {condition->with_new_children({replace_constants(l, mappings), replace_constants(r, mappings)}), mappings};
        if (left.first || right.first) return {condition->with_new_children({l, r}), mappings};
        return {{}, mappings};
    }
    if (const auto *either = dynamic_cast<const Or *>([&] { const auto planning_checked_borrow = condition; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        auto left = traverse(either->left(), true, null_is_false);
        auto right = traverse(either->right(), true, null_is_false);
        if (left.first || right.first)
            return {condition->with_new_children({left.first.value_or(either->left()), right.first.value_or(either->right())}), {}};
        return {};
    }
    if (const auto *negate = dynamic_cast<const Not *>([&] { const auto planning_checked_borrow = condition; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        auto child = traverse(negate->child(), true, false);
        if (child.first) return {condition->with_new_children({*child.first}), {}};
    }
    return {};
}
LogicalPlan::Ptr ConstantPropagation::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("ConstantPropagation: null plan");
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return has_constants(bits) && bits.contains_pattern(TreePattern::FILTER);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto *filter = dynamic_cast<const Filter *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!filter) return {};
        auto result = traverse(filter->condition(), true, true);
        if (!result.first) return {};
        return node->transform_expressions([&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            if (expression == filter->condition()) return *result.first;
            return {};
        });
    });
}
} // namespace lemo::catalyst
