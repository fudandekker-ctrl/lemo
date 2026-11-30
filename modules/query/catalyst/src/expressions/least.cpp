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
#include "lemo/catalyst/expressions/least.hpp"

namespace lemo::catalyst {
bool NativeLeastBinding::operator==(const NativeLeastBinding &other) const {
    return input_type.EqualsIncludingCollation(other.input_type) && consistent == other.consistent &&
        volatile_expression == other.volatile_expression && can_throw == other.can_throw;
}
size_t NativeLeastBinding::hash_code() const {
    return input_type.Hash() ^ (static_cast<size_t>(consistent) << 1) ^
        (static_cast<size_t>(volatile_expression) << 2) ^ (static_cast<size_t>(can_throw) << 3);
}
Least::Prepared Least::prepare(execution::PlanningOwnerAccess &access, Children pins,
                              std::optional<NativeLeastBinding> binding) {
    auto origin = capture_origin();
    std::vector<cppgc::Member<const Expression>> children;
    children.reserve(pins.size());
    for (const auto &child : pins) {
        if (!child) throw std::invalid_argument("null Least child");
        children.push_back(access.member(child));
    }
    std::optional<QualifiedNative<NativeLeastBinding>> native;
    if (binding) native.emplace(qualify_native(std::move(*binding)));
    Fields fields(std::make_tuple(std::move(children), std::move(native)));
    return {{std::move(origin), std::move(fields)}, std::move(pins)};
}
bool Least::binding_matches_input() const {
    return native_binding() && this->children().size() > 1 && children_resolved() &&
        std::all_of(this->children().begin(), this->children().end(), [&](const auto &child) {
            return !child->type_annotations() && !child->data_type().HasAlias() && !child->data_type().IsNested() &&
                child->data_type().EqualsIncludingCollation(native_binding()->input_type);
        });
}
execution::PlanningBorrow<const Least> Least::with_native_binding(NativeLeastBinding binding) const {
    auto access = execution::CurrentAccess::get();
    auto result = CurrentOrigin::with_origin(origin(), [&] { return NodeFactory<Least>::make(access, Children(this->children().begin(), this->children().end()), std::move(binding)); });
    result->copy_tags_from(*this);
    return result;
}
bool Least::nullable() const {
    return std::all_of(this->children().begin(), this->children().end(), [](const auto &child) { return child->nullable(); });
}
bool Least::foldable() const {
    return std::all_of(this->children().begin(), this->children().end(), [](const auto &child) { return child->foldable(); });
}
bool Least::deterministic() const {
    return binding_matches_input() && native_binding()->consistent && !native_binding()->volatile_expression && Expression::deterministic();
}
bool Least::throwable() const { return !binding_matches_input() || native_binding()->can_throw || Expression::throwable(); }
TypeCheckResult Least::check_input_data_types() const {
    if (this->children().size() <= 1) throw std::invalid_argument("WRONG_NUM_ARGS.WITHOUT_SUGGESTION: least requires > 1 inputs");
    const auto types = input_types_for_merging();
    for (const auto &type : types) if (!type.EqualsIncludingCollation(types[0])) {
        std::string names = "[";
        for (size_t i = 0; i < types.size(); ++i) { if (i) names += ", "; names += types[i].ToString(); }
        return {TypeCheckResult::Kind::DataTypeMismatch, "DATA_DIFF_TYPES", {{"functionName", "least"}, {"dataType", names + ']'}}};
    }
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "Least requires native ordering/builtin qualification for current inputs", {}};
    return {};
}
bool Least::same_parameters(const Expression &other) const { return native_binding() == static_cast<const Least &>(other).native_binding(); }
Expression::Ptr Least::compute_canonicalized() const {
    auto access = execution::CurrentAccess::get();
    // Native domains beyond the original INTEGER qualification retain their
    // order/grouping (e.g. floating signed-zero ties). Do not extend an
    // equivalence/reassociation proof merely because native evaluation binds.
    if(native_binding() && native_binding()->input_type!=duckdb::LogicalType::INTEGER)
        return Expression::compute_canonicalized();
    return NodeFactory<Least>::make(access, order_commutative(*this, [](const Expression &node) -> std::optional<Children> {
        if (const auto *least = dynamic_cast<const Least *>(&node)) return Children(least->children().begin(), least->children().end());
        return {};
    }), native_binding());
}
std::string Least::arg_string(int32_t fields) const {
    std::string text;
    for (const auto &child : this->children()) { if (!text.empty()) text += ", "; text += child->simple_string(fields); }
    return text;
}
std::string Least::code_arguments() const {
    std::string text = "Seq(";
    for (size_t i = 0; i < this->children().size(); ++i) { if (i) text += ','; text += this->children()[i]->as_code(); }
    return text + ')';
}
AnyTreeNode::JsonFields Least::json_fields() const {
    std::string text = "[";
    for (size_t i = 0; i < this->children().size(); ++i) { if (i) text += ','; text += this->children()[i]->to_json(); }
    return {{"children", text + ']'}, {"nativeBound", binding_matches_input() ? "true" : "false"}};
}
Greatest::Prepared Greatest::prepare(execution::PlanningOwnerAccess &access, Children pins,
                              std::optional<NativeGreatestBinding> binding) {
    auto origin = capture_origin();
    std::vector<cppgc::Member<const Expression>> children;
    children.reserve(pins.size());
    for (const auto &child : pins) {
        if (!child) throw std::invalid_argument("null Greatest child");
        children.push_back(access.member(child));
    }
    std::optional<QualifiedNative<NativeGreatestBinding>> native;
    if (binding) native.emplace(qualify_native(std::move(*binding)));
    Fields fields(std::make_tuple(std::move(children), std::move(native)));
    return {{std::move(origin), std::move(fields)}, std::move(pins)};
}
bool Greatest::binding_matches_input() const {
    return native_binding() && this->children().size() > 1 && children_resolved() &&
        std::all_of(this->children().begin(), this->children().end(), [&](const auto &child) {
            return !child->type_annotations() && !child->data_type().HasAlias() && !child->data_type().IsNested() &&
                child->data_type().EqualsIncludingCollation(native_binding()->input_type);
        });
}
execution::PlanningBorrow<const Greatest> Greatest::with_native_binding(NativeGreatestBinding binding) const {
    auto access = execution::CurrentAccess::get();
    auto result = CurrentOrigin::with_origin(origin(), [&] { return NodeFactory<Greatest>::make(access, Children(this->children().begin(), this->children().end()), std::move(binding)); });
    result->copy_tags_from(*this);
    return result;
}
bool Greatest::nullable() const {
    return std::all_of(this->children().begin(), this->children().end(), [](const auto &child) { return child->nullable(); });
}
bool Greatest::foldable() const {
    return std::all_of(this->children().begin(), this->children().end(), [](const auto &child) { return child->foldable(); });
}
bool Greatest::deterministic() const {
    return binding_matches_input() && native_binding()->consistent && !native_binding()->volatile_expression && Expression::deterministic();
}
bool Greatest::throwable() const { return !binding_matches_input() || native_binding()->can_throw || Expression::throwable(); }
TypeCheckResult Greatest::check_input_data_types() const {
    if (this->children().size() <= 1) throw std::invalid_argument("WRONG_NUM_ARGS.WITHOUT_SUGGESTION: greatest requires > 1 inputs");
    const auto types = input_types_for_merging();
    for (const auto &type : types) if (!type.EqualsIncludingCollation(types[0])) {
        std::string names = "[";
        for (size_t i = 0; i < types.size(); ++i) { if (i) names += ", "; names += types[i].ToString(); }
        return {TypeCheckResult::Kind::DataTypeMismatch, "DATA_DIFF_TYPES", {{"functionName", "greatest"}, {"dataType", names + ']'}}};
    }
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "Greatest requires native ordering/builtin qualification for current inputs", {}};
    return {};
}
bool Greatest::same_parameters(const Expression &other) const { return native_binding() == static_cast<const Greatest &>(other).native_binding(); }
Expression::Ptr Greatest::compute_canonicalized() const {
    auto access = execution::CurrentAccess::get();
    // Native domains beyond the exact INTEGER qualification retain their
    // order/grouping (e.g. floating signed-zero ties). Do not extend an
    // equivalence/reassociation proof merely because native evaluation binds.
    if(native_binding() && native_binding()->input_type!=duckdb::LogicalType::INTEGER)
        return Expression::compute_canonicalized();
    return NodeFactory<Greatest>::make(access, order_commutative(*this, [](const Expression &node) -> std::optional<Children> {
        if (const auto *greatest = dynamic_cast<const Greatest *>(&node)) return Children(greatest->children().begin(), greatest->children().end());
        return {};
    }), native_binding());
}
std::string Greatest::arg_string(int32_t fields) const {
    std::string text;
    for (const auto &child : this->children()) { if (!text.empty()) text += ", "; text += child->simple_string(fields); }
    return text;
}
std::string Greatest::code_arguments() const {
    std::string text = "Seq(";
    for (size_t i = 0; i < this->children().size(); ++i) { if (i) text += ','; text += this->children()[i]->as_code(); }
    return text + ')';
}
AnyTreeNode::JsonFields Greatest::json_fields() const {
    std::string text = "[";
    for (size_t i = 0; i < this->children().size(); ++i) { if (i) text += ','; text += this->children()[i]->to_json(); }
    return {{"children", text + ']'}, {"nativeBound", binding_matches_input() ? "true" : "false"}};
}
} // namespace lemo::catalyst
