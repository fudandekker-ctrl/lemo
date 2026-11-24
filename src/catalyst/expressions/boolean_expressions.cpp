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
#include "cspark/catalyst/expressions/boolean_expressions.hpp"

#include "cspark/catalyst/expressions/binary_comparison.hpp"

#include <type_traits>

namespace cspark::catalyst {
Expression::Ptr Not::compute_canonicalized() const {
    auto canonical = child()->canonicalized();
    const auto *comparison = dynamic_cast<const BinaryComparison *>(canonical.get());
    if (comparison) {
        auto l = comparison->left(), r = comparison->right();
        auto binding = comparison->native_binding();
        if (dynamic_cast<const GreaterThan *>(comparison)) return std::make_shared<LessThanOrEqual>(l,r,binding);
        if (dynamic_cast<const LessThan *>(comparison)) return std::make_shared<GreaterThanOrEqual>(l,r,binding);
        if (dynamic_cast<const GreaterThanOrEqual *>(comparison)) return std::make_shared<LessThan>(l,r,binding);
        if (dynamic_cast<const LessThanOrEqual *>(comparison)) return std::make_shared<GreaterThan>(l,r,binding);
    }
    return std::make_shared<Not>(canonical);
}

And::Prepared And::prepare(Ptr left, Ptr right, CommutativeOptions options) {
    Children raw_children{std::move(left), std::move(right)};
    auto origin = capture_origin();
    auto children = BinaryLike<Expression>::prepare_children(std::move(raw_children));
    return {std::move(origin), std::move(children), options};
}
And::And(Ptr left, Ptr right, CommutativeOptions options)
    : And(prepare(std::move(left), std::move(right), options)) {}
And::And(Prepared &&prepared) noexcept
    : Predicate(std::move(prepared.origin), std::move(prepared.children)), options_(prepared.options) {
    static_assert(std::is_nothrow_move_constructible_v<PreparedOrigin>);
    static_assert(std::is_nothrow_move_constructible_v<BinaryLike<Expression>::PreparedChildren>);
    static_assert(std::is_nothrow_copy_constructible_v<CommutativeOptions>);
}

Expression::Ptr And::compute_canonicalized() const {
    return build_canonicalized_plan(*this,[](const Expression &e)->std::optional<Children> {
        if (const auto *a=dynamic_cast<const And *>(&e)) return a->children();
        return {};
    },[this](Ptr l,Ptr r){return std::make_shared<And>(std::move(l),std::move(r),options_);},options_);
}
Expression::Ptr Or::compute_canonicalized() const {
    return build_canonicalized_plan(*this,[](const Expression &e)->std::optional<Children> {
        if (const auto *o=dynamic_cast<const Or *>(&e)) return o->children();
        return {};
    },[this](Ptr l,Ptr r){return std::make_shared<Or>(std::move(l),std::move(r),options_);},options_);
}
Expression::Ptr PredicateHelper::build_balanced_predicate(Expression::Children current, const PredicateBuilder &op) {
    if (current.empty()) throw std::invalid_argument("balanced predicate requires nonempty expressions");
    while (current.size() != 1) {
        Expression::Children next;
        next.reserve(current.size() / 2 + current.size() % 2);
        for (size_t i = 0; i < current.size(); i += 2)
            next.push_back(i + 1 == current.size() ? current[i] : op(current[i], current[i + 1]));
        current = std::move(next);
    }
    return current.front();
}
bool PredicateHelper::is_null_intolerant(const Expression::Ptr &expression) {
    return expression->null_intolerant() && std::all_of(expression->children().begin(),expression->children().end(),is_null_intolerant);
}
Expression::Children PredicateHelper::split_conjunctive_predicates(const Expression::Ptr &expression) {
    if (const auto *a=dynamic_cast<const And *>(expression.get())) {
        auto left=split_conjunctive_predicates(a->left()),right=split_conjunctive_predicates(a->right());
        left.insert(left.end(),right.begin(),right.end()); return left;
    }
    return {expression};
}
Expression::Children PredicateHelper::split_disjunctive_predicates(const Expression::Ptr &expression) {
    if (const auto *o=dynamic_cast<const Or *>(expression.get())) {
        auto left=split_disjunctive_predicates(o->left()),right=split_disjunctive_predicates(o->right());
        left.insert(left.end(),right.begin(),right.end()); return left;
    }
    return {expression};
}
std::optional<Expression::Ptr> PredicateHelper::extract_predicates_within_output_set(
    const Expression::Ptr &condition, const AttributeSet &output, CommutativeOptions options) {
    if (!condition) throw std::invalid_argument("null predicate extraction condition");
    if (const auto *conjunction = dynamic_cast<const And *>(condition.get())) {
        const auto left = extract_predicates_within_output_set(conjunction->left(), output, options);
        const auto right = extract_predicates_within_output_set(conjunction->right(), output, options);
        if (left && right) return std::make_shared<And>(*left, *right, options);
        return left ? left : right;
    }
    if (const auto *disjunction = dynamic_cast<const Or *>(condition.get())) {
        const auto left = extract_predicates_within_output_set(disjunction->left(), output, options);
        if (!left) return {};
        const auto right = extract_predicates_within_output_set(disjunction->right(), output, options);
        if (right) return std::make_shared<Or>(*left, *right, options);
        return {};
    }
    // Source assumes BooleanSimplification has already pushed NOT beneath
    // AND/OR. Do not distribute or invent a negation rewrite here.
    return condition->references().subset_of(output) ? std::optional<Expression::Ptr>(condition) : std::nullopt;
}
} // namespace cspark::catalyst
