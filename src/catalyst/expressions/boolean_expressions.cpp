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
#include "lemo/catalyst/expressions/boolean_expressions.hpp"

#include "lemo/catalyst/expressions/binary_comparison.hpp"

#include <type_traits>
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/in_set.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/catalyst/expressions/regexp_expressions.hpp"

namespace lemo::catalyst {
// predicates.scala:291-302: a heuristic classification, not evaluation.
bool PredicateHelper::is_likely_selective(const Expression::Ptr &expression) {
    auto access = CurrentAccess::get();
    if (auto node = access.cast<const Not>(expression)) return is_likely_selective(node->child());
    if (auto node = access.cast<const And>(expression)) return is_likely_selective(node->left()) || is_likely_selective(node->right());
    if (auto node = access.cast<const Or>(expression)) return is_likely_selective(node->left()) && is_likely_selective(node->right());
    return bool(access.cast<const StringRegexExpression>(expression)) || bool(access.cast<const BinaryComparison>(expression)) ||
        bool(access.cast<const In>(expression)) || bool(access.cast<const InSet>(expression)) ||
        bool(access.cast<const StringPredicate>(expression)) || bool(access.cast<const MultiLikeBase>(expression));
    // JVM ByteArrayMethods StaticInvoke has no producer in this native tree;
    // native string predicates retain their actual typed predicate class above.
}
Expression::Ptr Not::compute_canonicalized() const {
    auto access = execution::CurrentAccess::get();
    auto canonical = child()->canonicalized();
    const auto *comparison = dynamic_cast<const BinaryComparison *>(canonical.operator->());
    if (comparison) {
        auto l = comparison->left(), r = comparison->right();
        auto binding = comparison->native_binding();
        if (dynamic_cast<const GreaterThan *>(comparison)) return NodeFactory<LessThanOrEqual>::make(access, l,r,binding);
        if (dynamic_cast<const LessThan *>(comparison)) return NodeFactory<GreaterThanOrEqual>::make(access, l,r,binding);
        if (dynamic_cast<const GreaterThanOrEqual *>(comparison)) return NodeFactory<LessThan>::make(access, l,r,binding);
        if (dynamic_cast<const LessThanOrEqual *>(comparison)) return NodeFactory<GreaterThan>::make(access, l,r,binding);
    }
    return NodeFactory<Not>::make(access, canonical);
}

And::Prepared And::prepare(execution::PlanningOwnerAccess &access, Ptr left, Ptr right, CommutativeOptions options) {
    auto origin = capture_origin();
    Children pins{std::move(left), std::move(right)};
    auto children = BinaryLike<Expression>::prepare_children(access, pins);
    return {{std::move(origin), std::move(children), PlanningFields<int32_t>(std::make_tuple(options.multi_commutative_op_threshold))}, std::move(pins)};
}
And::And(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Predicate(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
Or::Prepared Or::prepare(execution::PlanningOwnerAccess &access, Ptr left, Ptr right, CommutativeOptions options) {
    auto origin = capture_origin();
    Children pins{std::move(left), std::move(right)};
    auto children = BinaryLike<Expression>::prepare_children(access, pins);
    return {{std::move(origin), std::move(children), PlanningFields<int32_t>(std::make_tuple(options.multi_commutative_op_threshold))}, std::move(pins)};
}
Or::Or(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Predicate(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}

Expression::Ptr And::compute_canonicalized() const {
    return build_canonicalized_plan(*this,[](const Expression &e)->std::optional<Children> {
        if (const auto *a=dynamic_cast<const And *>(&e)) return Children(a->children().begin(), a->children().end());
        return {};
    },[this](Ptr l,Ptr r){
        auto access = execution::CurrentAccess::get();return NodeFactory<And>::make(access, std::move(l),std::move(r),options());},options());
}
Expression::Ptr Or::compute_canonicalized() const {
    return build_canonicalized_plan(*this,[](const Expression &e)->std::optional<Children> {
        if (const auto *o=dynamic_cast<const Or *>(&e)) return Children(o->children().begin(), o->children().end());
        return {};
    },[this](Ptr l,Ptr r){
        auto access = execution::CurrentAccess::get();return NodeFactory<Or>::make(access, std::move(l),std::move(r),options());},options());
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
    if (const auto *a=dynamic_cast<const And *>(expression.operator->())) {
        auto left=split_conjunctive_predicates(a->left()),right=split_conjunctive_predicates(a->right());
        left.insert(left.end(),right.begin(),right.end()); return left;
    }
    return {expression};
}
Expression::Children PredicateHelper::split_disjunctive_predicates(const Expression::Ptr &expression) {
    if (const auto *o=dynamic_cast<const Or *>(expression.operator->())) {
        auto left=split_disjunctive_predicates(o->left()),right=split_disjunctive_predicates(o->right());
        left.insert(left.end(),right.begin(),right.end()); return left;
    }
    return {expression};
}
std::optional<Expression::Ptr> PredicateHelper::extract_predicates_within_output_set(
    const Expression::Ptr &condition, const AttributeSet &output, CommutativeOptions options) {
    if (!condition) throw std::invalid_argument("null predicate extraction condition");
    if (const auto *conjunction = dynamic_cast<const And *>(condition.operator->())) {
        auto access = execution::CurrentAccess::get();
        const auto left = extract_predicates_within_output_set(conjunction->left(), output, options);
        const auto right = extract_predicates_within_output_set(conjunction->right(), output, options);
        if (left && right) return NodeFactory<And>::make(access, *left, *right, options);
        return left ? left : right;
    }
    if (const auto *disjunction = dynamic_cast<const Or *>(condition.operator->())) {
        auto access = execution::CurrentAccess::get();
        const auto left = extract_predicates_within_output_set(disjunction->left(), output, options);
        if (!left) return {};
        const auto right = extract_predicates_within_output_set(disjunction->right(), output, options);
        if (right) return NodeFactory<Or>::make(access, *left, *right, options);
        return {};
    }
    // Source assumes BooleanSimplification has already pushed NOT beneath
    // AND/OR. Do not distribute or invent a negation rewrite here.
    return condition->references().subset_of(output) ? std::optional<Expression::Ptr>(condition) : std::nullopt;
}
} // namespace lemo::catalyst
