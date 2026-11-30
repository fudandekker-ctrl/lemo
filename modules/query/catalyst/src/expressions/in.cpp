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
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <algorithm>

namespace lemo::catalyst {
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
In::Prepared In::prepare(execution::PlanningOwnerAccess &access, Ptr value, Children list, bool legacy,
                        std::optional<NativeInBinding> binding) {
    return prepare(access, join_children(std::move(value), std::move(list)), legacy, std::move(binding));
}
In::Prepared In::prepare(execution::PlanningOwnerAccess &access, Children pins, bool legacy,
                        std::optional<NativeInBinding> binding) {
    auto origin = capture_origin();
    auto list = list_children(pins);
    std::vector<cppgc::Member<const Expression>> children, stored_list;
    children.reserve(pins.size()); stored_list.reserve(list.size());
    for (const auto &child : pins) children.push_back(access.member(child));
    for (const auto &child : list) stored_list.push_back(access.member(child));
    std::optional<QualifiedNative<NativeInBinding>> native;
    if (binding) native.emplace(qualify_native(std::move(*binding)));
    Fields fields(std::make_tuple(std::move(children), std::move(stored_list), legacy, std::move(native)));
    return {{std::move(origin), std::move(fields)}, std::move(pins)};
}
bool In::in_set_convertible() const {
    return std::all_of(this->list().begin(), this->list().end(), [](const auto &child) { return dynamic_cast<const Literal *>(child.operator->()); });
}
bool In::nullable() const {
    return std::any_of(this->children().begin(), this->children().end(), [](const auto &child) { return child->nullable(); });
}
bool In::binding_matches_input() const {
    if (!children_resolved() || !native_binding() || native_binding()->list_size != this->list().size() ||
        native_binding()->legacy_null_in_empty_behavior != legacy_null_in_empty_behavior()) return false;
    return std::all_of(this->children().begin(), this->children().end(), [&](const auto &child) {
        return child->data_type().EqualsIncludingCollation(native_binding()->input_type);
    });
}
TypeCheckResult In::check_input_data_types() const {
    for (const auto &item : this->list()) if (!item->data_type().EqualsIncludingCollation(value()->data_type())) {
        std::string names = "[";
        for (size_t i = 0; i < this->children().size(); ++i) { if (i) names += ", "; names += this->children()[i]->data_type().ToString(); }
        return {TypeCheckResult::Kind::DataTypeMismatch, "DATA_DIFF_TYPES", {{"functionName", "in"}, {"dataType", names + ']'}}};
    }
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "In requires native binding for identically typed operands", {}};
    return {};
}
bool In::deterministic() const {
    return binding_matches_input() && native_binding()->consistent && !native_binding()->volatile_expression && Expression::deterministic();
}
bool In::foldable() const {
    return deterministic() && std::all_of(this->children().begin(), this->children().end(), [](const auto &child) { return child->foldable(); });
}
bool In::throwable() const { return !binding_matches_input() || native_binding()->can_throw || Expression::throwable(); }
execution::PlanningBorrow<const In> In::with_native_binding(NativeInBinding binding) const {
    auto access = execution::CurrentAccess::get();
    auto result = CurrentOrigin::with_origin(origin(), [&] {
        return NodeFactory<In>::make(access, Children(this->children().begin(), this->children().end()), legacy_null_in_empty_behavior(), std::move(binding));
    });
    result->copy_tags_from(*this);
    return result;
}
bool In::same_parameters(const Expression &other) const {
    const auto &that = static_cast<const In &>(other);
    return legacy_null_in_empty_behavior() == that.legacy_null_in_empty_behavior() && native_binding() == that.native_binding();
}
size_t In::parameter_hash() const {
    size_t hash = legacy_null_in_empty_behavior();
    combine_hash(hash, native_binding() ? native_binding()->hash_code() ^ 1 : 0);
    return hash;
}
Expression::Ptr In::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<In>::make(access, std::move(children), legacy_null_in_empty_behavior(), native_binding());
}
Expression::Ptr In::compute_canonicalized() const {
    auto access = execution::CurrentAccess::get();
    auto canonical_value = value()->canonicalized();
    Children canonical_list;
    for (const auto &item : this->list()) canonical_list.push_back(item->canonicalized());
    std::stable_sort(canonical_list.begin(), canonical_list.end(), [](const auto &left, const auto &right) {
        return left->hash_code() < right->hash_code();
    });
    return NodeFactory<In>::make(access, canonical_value, std::move(canonical_list), legacy_null_in_empty_behavior(), native_binding());
}
std::string In::arg_string(int32_t fields) const {
    std::string result = value()->simple_string(fields) + " IN (";
    const auto count = std::min(lemo::catalyst::diagnostic_field_count(fields), this->list().size());
    for (size_t i = 0; i < count; ++i) { if (i) result += ','; result += this->list()[i]->simple_string(fields); }
    if (count < this->list().size()) result += (count ? ",... " : "... ") + std::to_string(this->list().size() - count) + " more fields";
    return result + ')';
}
std::string In::sql() const {
    std::string result = '(' + value()->sql() + " IN (";
    for (size_t i = 0; i < this->list().size(); ++i) { if (i) result += ", "; result += this->list()[i]->sql(); }
    return result + "))";
}
std::string In::code_arguments() const {
    std::string result = value()->as_code() + ",[";
    for (size_t i = 0; i < this->list().size(); ++i) { if (i) result += ','; result += this->list()[i]->as_code(); }
    return result + "]," + (legacy_null_in_empty_behavior() ? "true" : "false");
}
AnyTreeNode::JsonFields In::json_fields() const {
    std::string list = "[";
    for (size_t i = 0; i < this->list().size(); ++i) { if (i) list += ','; list += this->list()[i]->to_json(); }
    return {{"value", value()->to_json()}, {"list", list + ']'},
        {"legacyNullInEmptyBehavior", legacy_null_in_empty_behavior() ? "true" : "false"},
        {"nativeBound", binding_matches_input() ? "true" : "false"}};
}
} // namespace lemo::catalyst
