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
#include "cspark/catalyst/expressions/in.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <algorithm>

namespace cspark::catalyst {
namespace {
Expression::Children join_children(Expression::Ptr value, Expression::Children list) {
    if (!value) throw std::invalid_argument("null In value");
    list.insert(list.begin(), std::move(value));
    for (const auto &child : list) if (!child) throw std::invalid_argument("null In list child");
    return list;
}
Expression::Children list_children(const Expression::Children &children) {
    if (children.empty()) throw std::invalid_argument("In requires a value expression");
    for (const auto &child : children) if (!child) throw std::invalid_argument("null In child");
    return {children.begin() + 1, children.end()};
}
void combine_hash(size_t &hash, size_t value) { hash ^= value + 0x9e3779b9 + (hash << 6) + (hash >> 2); }
}
bool NativeInBinding::operator==(const NativeInBinding &other) const {
    return input_type.EqualsIncludingCollation(other.input_type) && list_size == other.list_size &&
        legacy_null_in_empty_behavior == other.legacy_null_in_empty_behavior && consistent == other.consistent &&
        volatile_expression == other.volatile_expression && can_throw == other.can_throw;
}
size_t NativeInBinding::hash_code() const {
    size_t hash = input_type.Hash();
    combine_hash(hash, list_size);
    for (bool value : {legacy_null_in_empty_behavior, consistent, volatile_expression, can_throw}) combine_hash(hash, value);
    return hash;
}
In::In(Ptr value, Children list, bool legacy, std::optional<NativeInBinding> binding)
    : In(join_children(std::move(value), std::move(list)), legacy, std::move(binding)) {}
In::In(Children expressions, bool legacy, std::optional<NativeInBinding> binding)
    : children_(std::move(expressions)), list_(list_children(children_)),
      legacy_null_in_empty_behavior_(legacy), binding_(std::move(binding)) {}
bool In::in_set_convertible() const {
    return std::all_of(list_.begin(), list_.end(), [](const auto &child) { return dynamic_cast<const Literal *>(child.get()); });
}
bool In::nullable() const {
    return std::any_of(children_.begin(), children_.end(), [](const auto &child) { return child->nullable(); });
}
bool In::binding_matches_input() const {
    if (!children_resolved() || !binding_ || binding_->list_size != list_.size() ||
        binding_->legacy_null_in_empty_behavior != legacy_null_in_empty_behavior_) return false;
    return std::all_of(children_.begin(), children_.end(), [&](const auto &child) {
        return child->data_type().EqualsIncludingCollation(binding_->input_type);
    });
}
TypeCheckResult In::check_input_data_types() const {
    for (const auto &item : list_) if (!item->data_type().EqualsIncludingCollation(value()->data_type())) {
        std::string names = "[";
        for (size_t i = 0; i < children_.size(); ++i) { if (i) names += ", "; names += children_[i]->data_type().ToString(); }
        return {TypeCheckResult::Kind::DataTypeMismatch, "DATA_DIFF_TYPES", {{"functionName", "in"}, {"dataType", names + ']'}}};
    }
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "In requires native binding for identically typed operands", {}};
    return {};
}
bool In::deterministic() const {
    return binding_matches_input() && binding_->consistent && !binding_->volatile_expression && Expression::deterministic();
}
bool In::foldable() const {
    return deterministic() && std::all_of(children_.begin(), children_.end(), [](const auto &child) { return child->foldable(); });
}
bool In::throwable() const { return !binding_matches_input() || binding_->can_throw || Expression::throwable(); }
std::shared_ptr<const In> In::with_native_binding(NativeInBinding binding) const {
    auto result = CurrentOrigin::with_origin(origin(), [&] {
        return std::make_shared<In>(children_, legacy_null_in_empty_behavior_, std::move(binding));
    });
    result->copy_tags_from(*this);
    return result;
}
bool In::same_parameters(const Expression &other) const {
    const auto &that = static_cast<const In &>(other);
    return legacy_null_in_empty_behavior_ == that.legacy_null_in_empty_behavior_ && binding_ == that.binding_;
}
size_t In::parameter_hash() const {
    size_t hash = legacy_null_in_empty_behavior_;
    combine_hash(hash, binding_ ? binding_->hash_code() ^ 1 : 0);
    return hash;
}
Expression::Ptr In::copy_with_children(Children children) const {
    return std::make_shared<In>(std::move(children), legacy_null_in_empty_behavior_, binding_);
}
Expression::Ptr In::compute_canonicalized() const {
    auto canonical_value = value()->canonicalized();
    Children canonical_list;
    for (const auto &item : list_) canonical_list.push_back(item->canonicalized());
    std::stable_sort(canonical_list.begin(), canonical_list.end(), [](const auto &left, const auto &right) {
        return left->hash_code() < right->hash_code();
    });
    return std::make_shared<In>(canonical_value, std::move(canonical_list), legacy_null_in_empty_behavior_, binding_);
}
std::string In::arg_string(size_t fields) const {
    std::string result = value()->simple_string(fields) + " IN (";
    const auto count = std::min(fields, list_.size());
    for (size_t i = 0; i < count; ++i) { if (i) result += ','; result += list_[i]->simple_string(fields); }
    if (count < list_.size()) result += (count ? ",... " : "... ") + std::to_string(list_.size() - count) + " more fields";
    return result + ')';
}
std::string In::sql() const {
    std::string result = '(' + value()->sql() + " IN (";
    for (size_t i = 0; i < list_.size(); ++i) { if (i) result += ", "; result += list_[i]->sql(); }
    return result + "))";
}
std::string In::code_arguments() const {
    std::string result = value()->as_code() + ",[";
    for (size_t i = 0; i < list_.size(); ++i) { if (i) result += ','; result += list_[i]->as_code(); }
    return result + "]," + (legacy_null_in_empty_behavior_ ? "true" : "false");
}
AnyTreeNode::JsonFields In::json_fields() const {
    std::string list = "[";
    for (size_t i = 0; i < list_.size(); ++i) { if (i) list += ','; list += list_[i]->to_json(); }
    return {{"value", value()->to_json()}, {"list", list + ']'},
        {"legacyNullInEmptyBehavior", legacy_null_in_empty_behavior_ ? "true" : "false"},
        {"nativeBound", binding_matches_input() ? "true" : "false"}};
}
} // namespace cspark::catalyst
