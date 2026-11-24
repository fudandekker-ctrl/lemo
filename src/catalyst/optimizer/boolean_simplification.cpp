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
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
namespace cspark::catalyst {
namespace {
using Expr = Expression::Ptr;
std::optional<bool> boolean_literal(const Expr &e) {
    const auto *literal = dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (!literal || literal->data_type() != duckdb::LogicalType::BOOLEAN || literal->value().IsNull()) return {};
    return literal->value().GetValue<bool>();
}
bool literal(const Expr &e, bool value) { return boolean_literal(e) == std::optional<bool>(value); }
bool negated_equal(const Expr &a, const Expr &b) { return [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, a); }()->semantic_equals(*b); }
Expr complement(const Expr &a, bool result) {
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<If>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<IsNull>::make(access, a); }(), [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(a->data_type()), a->type_annotations()); }(), result ? Literal::true_literal() : Literal::false_literal()); }();
}
Expression::Children split(const Expr &e, bool conjunction) {
    return conjunction ? PredicateHelper::split_conjunctive_predicates(e) : PredicateHelper::split_disjunctive_predicates(e);
}
bool contains(const Expression::Children &expressions, const Expr &e) {
    return std::any_of(expressions.begin(), expressions.end(), [&](const Expr &other) { return e->semantic_equals(*other); });
}
}
Expression::Ptr BooleanSimplification::combine(const Expr &a, const Expr &b, bool conjunction) const {
    if (conjunction) return [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, a, b, options_value()); }();
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Or>::make(access, a, b, options_value()); }();
}
Expression::Ptr BooleanSimplification::reduce(const Expression::Children &expressions, bool conjunction) const {
    auto result = expressions.at(0);
    for (size_t i = 1; i < expressions.size(); ++i) result = combine(result, expressions[i], conjunction);
    return result;
}
std::optional<Expression::Ptr> BooleanSimplification::simplify(const Expr &e) const {
    const auto *and_node = dynamic_cast<const And *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    const auto *or_node = dynamic_cast<const Or *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (and_node || or_node) {
        const bool is_and = and_node != nullptr;
        const auto &a = e->children()[0], &b = e->children()[1];
        // Preserve the source first-match order for literals.
        if (is_and && literal(a, true)) return b;
        if (is_and && literal(b, true)) return a;
        if (!is_and && literal(a, false)) return b;
        if (!is_and && literal(b, false)) return a;
        if (is_and && (literal(a, false) || literal(b, false))) return Literal::false_literal();
        if (!is_and && (literal(a, true) || literal(b, true))) return Literal::true_literal();
        if (negated_equal(a, b)) return complement(a, !is_and);
        if (a->semantic_equals(*[&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, b); }())) return complement(b, !is_and);
        if (a->semantic_equals(*b)) return a;
        // Eight nullable-sensitive absorption patterns, in original operand order.
        const auto *right_or = dynamic_cast<const Or *>([&] { const auto planning_checked_borrow = b; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        const auto *left_or = dynamic_cast<const Or *>([&] { const auto planning_checked_borrow = a; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        const auto *right_and = dynamic_cast<const And *>([&] { const auto planning_checked_borrow = b; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        const auto *left_and = dynamic_cast<const And *>([&] { const auto planning_checked_borrow = a; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (is_and && right_or && !a->nullable()) {
            if (negated_equal(a, right_or->left())) return combine(a, right_or->right(), true);
            if (negated_equal(a, right_or->right())) return combine(a, right_or->left(), true);
        }
        if (is_and && left_or && !b->nullable()) {
            if (left_or->left()->semantic_equals(*[&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, b); }())) return combine(left_or->right(), b, true);
            if (left_or->right()->semantic_equals(*[&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, b); }())) return combine(left_or->left(), b, true);
        }
        if (!is_and && right_and && !a->nullable()) {
            if (negated_equal(a, right_and->left())) return combine(a, right_and->right(), false);
            if (negated_equal(a, right_and->right())) return combine(a, right_and->left(), false);
        }
        if (!is_and && left_and && !b->nullable()) {
            if (left_and->left()->semantic_equals(*[&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, b); }())) return combine(left_and->right(), b, false);
            if (left_and->right()->semantic_equals(*[&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, b); }())) return combine(left_and->left(), b, false);
        }
        const auto lhs = split(a, !is_and), rhs = split(b, !is_and);
        Expression::Children common;
        for (const auto &part : lhs) if (contains(rhs, part)) common.push_back(part);
        if (!common.empty()) {
            Expression::Children ldiff, rdiff;
            for (const auto &part : lhs) if (!contains(common, part)) ldiff.push_back(part);
            for (const auto &part : rhs) if (!contains(common, part)) rdiff.push_back(part);
            if (ldiff.empty() || rdiff.empty()) return reduce(common, !is_and);
            common.push_back(combine(reduce(ldiff, !is_and), reduce(rdiff, !is_and), is_and));
            return reduce(common, !is_and);
        }
        auto all = split(a, is_and); const auto rest = split(b, is_and);
        all.insert(all.end(), rest.begin(), rest.end());
        const ExpressionSet distinct(all);
        if (all.size() == distinct.size()) return e;
        return build_balanced_predicate(distinct.iterator(), [&](const Expr &l, const Expr &r) { return combine(l, r, is_and); });
    }
    if (const auto *not_node = dynamic_cast<const Not *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        const auto &child = not_node->child();
        if (literal(child, true)) return Literal::false_literal();
        if (literal(child, false)) return Literal::true_literal();
        if (const auto *comparison = dynamic_cast<const BinaryComparison *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            // The type-only binding is shared by the four native ordering operations.
            if (comparison->binding_matches_input() && comparison->is_ordering_comparison()) {
                const auto &l = comparison->left(), &r = comparison->right(); const auto binding = comparison->native_binding();
                if (dynamic_cast<const GreaterThan *>(comparison)) return [&] { auto access = CurrentAccess::get(); return NodeFactory<LessThanOrEqual>::make(access, l, r, binding); }();
                if (dynamic_cast<const GreaterThanOrEqual *>(comparison)) return [&] { auto access = CurrentAccess::get(); return NodeFactory<LessThan>::make(access, l, r, binding); }();
                if (dynamic_cast<const LessThan *>(comparison)) return [&] { auto access = CurrentAccess::get(); return NodeFactory<GreaterThanOrEqual>::make(access, l, r, binding); }();
                if (dynamic_cast<const LessThanOrEqual *>(comparison)) return [&] { auto access = CurrentAccess::get(); return NodeFactory<GreaterThan>::make(access, l, r, binding); }();
            }
        }
        if (const auto *o = dynamic_cast<const Or *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return combine([&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, o->left()); }(), [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, o->right()); }(), true);
        if (const auto *a = dynamic_cast<const And *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return combine([&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, a->left()); }(), [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, a->right()); }(), false);
        if (const auto *n = dynamic_cast<const Not *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return n->child();
        if (const auto *n = dynamic_cast<const IsNull *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<IsNotNull>::make(access, n->child()); }();
        if (const auto *n = dynamic_cast<const IsNotNull *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<IsNull>::make(access, n->child()); }();
    }
    return {};
}
LogicalPlan::Ptr BooleanSimplification::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null BooleanSimplification plan");
    const auto relevant = [](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::AND) || bits.contains_pattern(TreePattern::OR) || bits.contains_pattern(TreePattern::NOT); };
    return plan->transform_with_pruning(relevant, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        return node->transform_expressions_up_with_pruning(relevant, rule_id(), [&](const Expr &expression) { return simplify(expression); });
    });
}
} // namespace cspark::catalyst
