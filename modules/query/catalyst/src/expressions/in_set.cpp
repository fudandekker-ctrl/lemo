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
#include "lemo/catalyst/expressions/in_set.hpp"
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <algorithm>

namespace lemo::catalyst {
size_t LiteralValueSet::Hash::operator()(const duckdb::Value &value) const {
    return static_cast<size_t>(duckdb::BoundConstantExpression(value).Hash());
}
bool LiteralValueSet::Equal::operator()(const duckdb::Value &left, const duckdb::Value &right) const {
    // Native LogicalType::operator== deliberately ignores string collation.
    return left.type().EqualsIncludingCollation(right.type()) &&
        duckdb::BoundConstantExpression(left).Equals(duckdb::BoundConstantExpression(right));
}
struct LiteralValueSet::Data {
    Storage values;
    bool has_null = false;
    size_t hash = 0;
};
LiteralValueSet::LiteralValueSet(std::vector<duckdb::Value> values) : data_([&] {
    auto data = std::make_shared<Data>();
    data->values.reserve(values.size());
    for (auto &value : values) {
        if (!value.IsValid()) throw std::invalid_argument("LiteralValueSet requires valid DuckDB values");
        data->values.insert(std::move(value));
    }
    for (const auto &value : data->values) {
        data->has_null |= value.IsNull();
        data->hash += Hash{}(value); // Commutative: iteration order is not set identity.
    }
    data->hash ^= data->values.size();
    return data;
}()) {}
size_t LiteralValueSet::size() const { return data_->values.size(); }
bool LiteralValueSet::has_null() const { return data_->has_null; }
size_t LiteralValueSet::hash_code() const { return data_->hash; }
LiteralValueSet::const_iterator LiteralValueSet::begin() const { return data_->values.begin(); }
LiteralValueSet::const_iterator LiteralValueSet::end() const { return data_->values.end(); }
bool LiteralValueSet::contains_literal(const duckdb::Value &value) const {
    if (!value.IsValid()) throw std::invalid_argument("LiteralValueSet lookup requires a valid DuckDB value");
    return data_->values.find(value) != data_->values.end();
}
bool LiteralValueSet::operator==(const LiteralValueSet &other) const {
    if (size() != other.size()) return false;
    // unordered_set::operator== would use Value::operator==, which is a
    // different native contract. Use our constant-description comparator.
    return std::all_of(begin(), end(), [&](const auto &value) { return other.contains_literal(value); });
}
InSet::Prepared InSet::prepare(execution::PlanningOwnerAccess &access, Ptr child,
    std::shared_ptr<const LiteralValueSet> hset, bool legacy, std::optional<NativeInBinding> binding) {
    auto origin = capture_origin();
    Children pins{std::move(child)};
    auto children = UnaryLike<Expression>::prepare_children(access, pins);
    if (!hset) throw std::invalid_argument("null InSet hset");
    // Rebuild external sets from owned native values: copying LiteralValueSet
    // would retain its Data and every Value/type-info control block.
    std::vector<duckdb::Value> values;
    values.reserve(hset->size());
    for (const auto &value : *hset)
        values.push_back(NativeQualification<duckdb::Value>::prepare(value));
    auto native_set = qualify_native(NativeLiteralValueSetPayload(LiteralValueSet(std::move(values))));
    std::optional<QualifiedNative<NativeInBinding>> native;
    if (binding) native.emplace(qualify_native(std::move(*binding)));
    Fields fields(std::make_tuple(std::move(native_set), legacy, std::move(native)));
    return {{std::move(origin), std::move(children), std::move(fields)}, std::move(pins)};
}
InSet::Prepared InSet::prepare(execution::PlanningOwnerAccess &access, Ptr child,
    NativeLiteralValueSetPayload payload, bool legacy, std::optional<NativeInBinding> binding) {
    auto origin = capture_origin();
    Children pins{std::move(child)};
    auto children = UnaryLike<Expression>::prepare_children(access, pins);
    auto native_set = qualify_native(std::move(payload));
    std::optional<QualifiedNative<NativeInBinding>> native;
    if (binding) native.emplace(qualify_native(std::move(*binding)));
    Fields fields(std::make_tuple(std::move(native_set), legacy, std::move(native)));
    return {{std::move(origin), std::move(children), std::move(fields)}, std::move(pins)};
}
InSet::Prepared InSet::prepare(execution::PlanningOwnerAccess &access, Ptr child,
    LiteralValueSet hset, bool legacy, std::optional<NativeInBinding> binding) {
    return prepare(access, std::move(child), std::make_shared<const LiteralValueSet>(std::move(hset)), legacy, std::move(binding));
}
bool InSet::binding_matches_input() const {
    if (!child()->resolved() || !native_binding() || native_binding()->list_size != hset().size() ||
        native_binding()->legacy_null_in_empty_behavior != legacy_null_in_empty_behavior() ||
        !native_binding()->input_type.EqualsIncludingCollation(child()->data_type())) return false;
    return std::all_of(hset().begin(), hset().end(), [&](const auto &value) {
        return value.type().EqualsIncludingCollation(native_binding()->input_type);
    });
}
TypeCheckResult InSet::check_input_data_types() const {
    for (const auto &value : hset()) if (!value.type().EqualsIncludingCollation(child()->data_type()))
        return {TypeCheckResult::Kind::DataTypeMismatch, "DATA_DIFF_TYPES", {{"functionName", "inset"},
            {"dataType", '[' + child()->data_type().ToString() + ", " + value.type().ToString() + ']'}}};
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "InSet requires native binding for identically typed operands", {}};
    return {};
}
bool InSet::deterministic() const {
    return binding_matches_input() && native_binding()->consistent && !native_binding()->volatile_expression && child()->deterministic();
}
bool InSet::foldable() const { return deterministic() && UnaryExpression::foldable(); }
bool InSet::throwable() const { return !binding_matches_input() || native_binding()->can_throw || child()->throwable(); }
execution::PlanningBorrow<const InSet> InSet::with_native_binding(NativeInBinding binding) const {
    auto access = execution::CurrentAccess::get();
    auto result = CurrentOrigin::with_origin(origin(), [&] {
        return NodeFactory<InSet>::make(access, child(), fields_.get<0>().get(), legacy_null_in_empty_behavior(), std::move(binding));
    });
    result->copy_tags_from(*this);
    return result;
}
bool InSet::same_parameters(const Expression &other) const {
    const auto &that = static_cast<const InSet &>(other);
    return legacy_null_in_empty_behavior() == that.legacy_null_in_empty_behavior() && native_binding() == that.native_binding() && hset() == that.hset();
}
size_t InSet::parameter_hash() const {
    size_t hash = hset().hash_code();
    hash ^= static_cast<size_t>(legacy_null_in_empty_behavior()) + 0x9e3779b9 + (hash << 6) + (hash >> 2);
    hash ^= (native_binding() ? native_binding()->hash_code() ^ 1 : 0) + 0x9e3779b9 + (hash << 6) + (hash >> 2);
    return hash;
}
Expression::Ptr InSet::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("InSet arity");
    return NodeFactory<InSet>::make(access, children[0], fields_.get<0>().get(), legacy_null_in_empty_behavior(), native_binding());
}
std::string InSet::arg_string(int32_t fields) const {
    if (!child()->resolved()) return child()->simple_string(fields) + " INSET (values with unresolved data types)";
    std::vector<std::string> values;
    for (const auto &value : hset()) {
        if (values.size() >= lemo::catalyst::diagnostic_field_count(fields)) break;
        values.push_back(value.ToString());
    }
    if (hset().size() <= lemo::catalyst::diagnostic_field_count(fields)) std::sort(values.begin(), values.end());
    std::string result = child()->simple_string(fields) + " INSET ";
    for (size_t i = 0; i < values.size(); ++i) { if (i) result += ", "; result += values[i]; }
    if (values.size() < hset().size()) result += ", ... " + std::to_string(hset().size() - values.size()) + " more fields";
    return result;
}
std::string InSet::sql() const {
    std::vector<std::string> values;
    for (const auto &value : hset()) values.push_back(value.ToSQLString());
    std::sort(values.begin(), values.end());
    std::string result = '(' + child()->sql() + " IN (";
    for (size_t i = 0; i < values.size(); ++i) { if (i) result += ", "; result += values[i]; }
    return result + "))";
}
std::string InSet::code_arguments() const {
    std::vector<std::string> values;
    for (const auto &value : hset()) values.push_back(quote_json(value.ToString()) + ":" + quote_json(value.type().ToString()));
    std::sort(values.begin(), values.end());
    std::string result = child()->as_code() + ",{";
    for (size_t i = 0; i < values.size(); ++i) { if (i) result += ','; result += values[i]; }
    return result + "}," + (legacy_null_in_empty_behavior() ? "true" : "false");
}
AnyTreeNode::JsonFields InSet::json_fields() const {
    std::vector<std::string> values;
    for (const auto &value : hset()) values.push_back("{\"value\":" + (value.IsNull() ? std::string("null") : quote_json(value.ToString())) +
        ",\"dataType\":" + quote_json(value.type().ToString()) + '}');
    std::sort(values.begin(), values.end());
    std::string set = "[";
    for (size_t i = 0; i < values.size(); ++i) { if (i) set += ','; set += values[i]; }
    return {{"child", child()->to_json()}, {"hset", set + ']'},
        {"legacyNullInEmptyBehavior", legacy_null_in_empty_behavior() ? "true" : "false"},
        {"nativeBound", binding_matches_input() ? "true" : "false"}};
}
} // namespace lemo::catalyst
