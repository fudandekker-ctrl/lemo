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
#include "cspark/catalyst/expressions/sort_order.hpp"

namespace cspark::catalyst {
namespace {
Expression::Children sort_children(Expression::Ptr child, Expression::Children same_order) {
    if (!child) throw std::invalid_argument("null SortOrder child");
    for (const auto &expression : same_order) if (!expression) throw std::invalid_argument("null SortOrder equivalent expression");
    same_order.insert(same_order.begin(), std::move(child));
    return same_order;
}
}
SortOrder::Prepared SortOrder::prepare(PlanningOwnerAccess &access, Ptr child, SortDirection direction,
    NullOrdering null_ordering, Children same_order, std::optional<NativeOrderingBinding> binding) {
    auto origin = capture_origin();
    auto children = sort_children(std::move(child), std::move(same_order));
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(children.size());
    for (const auto &expression : children) stored.push_back(access.member(expression));
    std::optional<QualifiedNative<NativeOrderingBinding>> native;
    if (binding) native.emplace(qualify_native(std::move(*binding)));
    return {{std::move(origin), Fields(std::make_tuple(std::move(stored), direction.is_ascending(),
        null_ordering.is_nulls_first(), std::move(native)))}};
}
SortOrder::Prepared SortOrder::prepare(PlanningOwnerAccess &access, Ptr child, SortDirection direction, Children same_order) {
    return prepare(access, std::move(child), direction, direction.default_null_ordering(), std::move(same_order));
}
bool SortOrder::binding_matches_input() const {
    return child()->resolved() && native_binding() && native_binding()->input_type.EqualsIncludingCollation(data_type());
}
TypeCheckResult SortOrder::check_input_data_types() const {
    return binding_matches_input() ? TypeCheckResult{} : TypeCheckResult{TypeCheckResult::Kind::Failure,"SortOrder requires native ordering capability binding",{}};
}
PlanningBorrow<const SortOrder> SortOrder::with_native_binding(NativeOrderingBinding binding) const {
    auto access = execution::CurrentAccess::get();
    auto result=CurrentOrigin::with_origin(origin(),[&] { return NodeFactory<SortOrder>::make(access, child(),direction(),null_ordering(),same_order_expressions(),std::move(binding)); });
    result->copy_tags_from(*this);
    return result;
}
bool SortOrder::satisfies(const SortOrder &required) const {
    return std::any_of(this->children().begin(), this->children().end(), [&](const auto &key) { return required.child()->semantic_equals(*key); }) &&
        direction() == required.direction() && null_ordering() == required.null_ordering();
}
bool SortOrder::ordering_satisfies(const Ordering &ordering, const Ordering &required) {
    if (required.empty()) return true;
    if (required.size() > ordering.size()) return false;
    for (size_t i = 0; i < required.size(); ++i) {
        if (!ordering[i] || !required[i]) throw std::invalid_argument("null sort ordering entry");
        if (!ordering[i]->satisfies(*required[i])) return false;
    }
    return true;
}
bool SortOrder::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const SortOrder &>(expression);
    return direction() == other.direction() && null_ordering() == other.null_ordering() && native_binding() == other.native_binding();
}
size_t SortOrder::parameter_hash() const { return ((static_cast<size_t>(is_ascending()) << 1) | static_cast<size_t>(null_ordering().is_nulls_first())) ^ (native_binding() ? native_binding()->input_type.Hash() ^ (native_binding()->prepared_type.Hash()<<1) ^ 1 : 0); }
Expression::Ptr SortOrder::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.empty()) throw std::invalid_argument("SortOrder requires a primary child");
    Children same_order(children.begin() + 1, children.end());
    return NodeFactory<SortOrder>::make(access, children[0], direction(), null_ordering(), std::move(same_order),native_binding());
}
std::string SortOrder::arg_string(size_t fields) const { return child()->simple_string(fields) + ' ' + direction().sql() + ' ' + null_ordering().sql(); }
std::string SortOrder::code_arguments() const {
    std::string result = child()->as_code() + ',' + direction().sql() + ',' + null_ordering().sql() + ",[";
    for (size_t i = 1; i < this->children().size(); ++i) { if (i > 1) result += ','; result += this->children()[i]->as_code(); }
    return result + ']';
}
AnyTreeNode::JsonFields SortOrder::json_fields() const {
    std::string same_order = "[";
    for (size_t i = 1; i < this->children().size(); ++i) { if (i > 1) same_order += ','; same_order += this->children()[i]->to_json(); }
    return {{"child", child()->to_json()}, {"direction", quote_json(direction().sql())}, {"nullOrdering", quote_json(null_ordering().sql())}, {"sameOrderExpressions", same_order + ']'},{"nativeBound",binding_matches_input()?"true":"false"}};
}
} // namespace cspark::catalyst
