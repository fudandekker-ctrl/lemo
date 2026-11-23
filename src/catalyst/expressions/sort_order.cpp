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
SortOrder::SortOrder(Ptr child, SortDirection direction, NullOrdering null_ordering, Children same_order_expressions,std::optional<NativeOrderingBinding> binding)
    : children_(sort_children(std::move(child), std::move(same_order_expressions))), direction_(direction), null_ordering_(null_ordering),binding_(std::move(binding)) {}
bool SortOrder::binding_matches_input() const {
    return child()->resolved() && binding_ && binding_->input_type.EqualsIncludingCollation(data_type());
}
TypeCheckResult SortOrder::check_input_data_types() const {
    return binding_matches_input() ? TypeCheckResult{} : TypeCheckResult{TypeCheckResult::Kind::Failure,"SortOrder requires native ordering capability binding",{}};
}
std::shared_ptr<const SortOrder> SortOrder::with_native_binding(NativeOrderingBinding binding) const {
    auto result=CurrentOrigin::with_origin(origin(),[&] { return std::make_shared<SortOrder>(child(),direction_,null_ordering_,same_order_expressions(),std::move(binding)); });
    result->copy_tags_from(*this);
    return result;
}
bool SortOrder::satisfies(const SortOrder &required) const {
    return std::any_of(children_.begin(), children_.end(), [&](const auto &key) { return required.child()->semantic_equals(*key); }) &&
        direction_ == required.direction_ && null_ordering_ == required.null_ordering_;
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
    return direction_ == other.direction_ && null_ordering_ == other.null_ordering_ && binding_ == other.binding_;
}
size_t SortOrder::parameter_hash() const { return ((static_cast<size_t>(is_ascending()) << 1) | static_cast<size_t>(null_ordering_.is_nulls_first())) ^ (binding_ ? binding_->input_type.Hash() ^ (binding_->prepared_type.Hash()<<1) ^ 1 : 0); }
Expression::Ptr SortOrder::copy_with_children(Children children) const {
    if (children.empty()) throw std::invalid_argument("SortOrder requires a primary child");
    Children same_order(children.begin() + 1, children.end());
    return std::make_shared<SortOrder>(children[0], direction_, null_ordering_, std::move(same_order),binding_);
}
std::string SortOrder::arg_string(size_t fields) const { return child()->simple_string(fields) + ' ' + direction_.sql() + ' ' + null_ordering_.sql(); }
std::string SortOrder::code_arguments() const {
    std::string result = child()->as_code() + ',' + direction_.sql() + ',' + null_ordering_.sql() + ",[";
    for (size_t i = 1; i < children_.size(); ++i) { if (i > 1) result += ','; result += children_[i]->as_code(); }
    return result + ']';
}
AnyTreeNode::JsonFields SortOrder::json_fields() const {
    std::string same_order = "[";
    for (size_t i = 1; i < children_.size(); ++i) { if (i > 1) same_order += ','; same_order += children_[i]->to_json(); }
    return {{"child", child()->to_json()}, {"direction", quote_json(direction_.sql())}, {"nullOrdering", quote_json(null_ordering_.sql())}, {"sameOrderExpressions", same_order + ']'},{"nativeBound",binding_matches_input()?"true":"false"}};
}
} // namespace cspark::catalyst
