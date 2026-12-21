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
#include "lemo/catalyst/expressions/binary_comparison.hpp"

namespace lemo::catalyst {
bool NativeComparisonBinding::operator==(const NativeComparisonBinding &other) const {
    return input_type.EqualsIncludingCollation(other.input_type) && consistent == other.consistent &&
        volatile_expression == other.volatile_expression && can_throw == other.can_throw &&
        null_intolerant == other.null_intolerant && substitution_safe == other.substitution_safe && ordering == other.ordering &&
        non_null_inputs_produce_non_null == other.non_null_inputs_produce_non_null;
}
size_t NativeComparisonBinding::hash_code() const {
    size_t hash = input_type.Hash();
    for (bool value : {consistent, volatile_expression, can_throw, null_intolerant, substitution_safe, ordering, non_null_inputs_produce_non_null})
        hash ^= static_cast<size_t>(value) + 0x9e3779b9 + (hash << 6) + (hash >> 2);
    return hash;
}
bool BinaryComparison::is_ordering_comparison() const {
    return dynamic_cast<const LessThan *>(this) || dynamic_cast<const LessThanOrEqual *>(this) ||
        dynamic_cast<const GreaterThan *>(this) || dynamic_cast<const GreaterThanOrEqual *>(this);
}
bool BinaryComparison::binding_matches_input() const {
    const auto scope = BinaryBindingCheckScope::current();
    if (scope && binding_verified_in_ == scope) return true;
    const bool matches = children_resolved() && native_binding() && native_binding()->ordering == is_ordering_comparison() && native_binding()->input_type.EqualsIncludingCollation(left()->data_type()) &&
        native_binding()->input_type.EqualsIncludingCollation(right()->data_type());
    if (matches && scope) binding_verified_in_ = scope;
    return matches;
}
TypeCheckResult BinaryComparison::check_input_data_types() const {
    const auto check = BinaryOperator::check_input_data_types();
    if (check.is_failure()) return check;
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "Comparison requires native binding for identically typed operands", {}};
    return {};
}
bool BinaryComparison::deterministic() const {
    return binding_matches_input() && native_binding()->consistent && !native_binding()->volatile_expression &&
        left()->deterministic() && right()->deterministic();
}
bool BinaryComparison::foldable() const { return deterministic() && BinaryExpression::foldable(); }
bool BinaryComparison::throwable() const { return !binding_matches_input() || native_binding()->can_throw || left()->throwable() || right()->throwable(); }
execution::PlanningBorrow<const BinaryComparison> BinaryComparison::with_native_binding(NativeComparisonBinding binding) const {
    auto result = CurrentOrigin::with_origin(origin(), [&] { return rebuild(left(), right(), std::move(binding)); });
    result->copy_tags_from(*this);
    return result;
}
bool BinaryComparison::same_parameters(const Expression &other) const { return native_binding() == static_cast<const BinaryComparison &>(other).native_binding(); }
size_t BinaryComparison::parameter_hash() const { return native_binding() ? native_binding()->hash_code() ^ 1 : 0; }
Expression::Ptr BinaryComparison::copy_with_children(Children children) const {
    if (children.size() != 2) throw std::invalid_argument("BinaryComparison arity");
    return rebuild(children[0], children[1], native_binding());
}
Expression::Ptr BinaryComparison::compute_canonicalized() const {
    auto l = left()->canonicalized(), r = right()->canonicalized();
    // Match Spark's strict hash comparison, including its unchanged tie case.
    if (l->hash_code() > r->hash_code()) {
        auto access = execution::CurrentAccess::get();
        if (dynamic_cast<const LessThan *>(this)) return NodeFactory<GreaterThan>::make(access, r,l,native_binding());
        if (dynamic_cast<const GreaterThan *>(this)) return NodeFactory<LessThan>::make(access, r,l,native_binding());
        if (dynamic_cast<const LessThanOrEqual *>(this)) return NodeFactory<GreaterThanOrEqual>::make(access, r,l,native_binding());
        if (dynamic_cast<const GreaterThanOrEqual *>(this)) return NodeFactory<LessThanOrEqual>::make(access, r,l,native_binding());
        if (dynamic_cast<const EqualTo *>(this) || dynamic_cast<const EqualNullSafe *>(this)) std::swap(l,r);
    }
    return rebuild(std::move(l),std::move(r),native_binding());
}
AnyTreeNode::JsonFields BinaryComparison::json_fields() const {
    return {{"left",left()->to_json()},{"right",right()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}};
}
std::optional<std::pair<Expression::Ptr, Expression::Ptr>> Equality::unapply(const Expression &expression) {
    if (const auto *equal = dynamic_cast<const EqualTo *>(&expression)) return std::make_pair(equal->left(), equal->right());
    if (const auto *equal = dynamic_cast<const EqualNullSafe *>(&expression)) return std::make_pair(equal->left(), equal->right());
    return {};
}
} // namespace lemo::catalyst
