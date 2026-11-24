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
#include "cspark/catalyst/expressions/cast.hpp"

namespace cspark::catalyst {
namespace {
void combine(size_t &hash, size_t value) { hash ^= value + 0x9e3779b9 + (hash << 6) + (hash >> 2); }
}
UpCast::Prepared UpCast::prepare(execution::PlanningOwnerAccess &access, Ptr child, Target target,
                                std::vector<std::string> path) {
    auto origin = capture_origin();
    Children pins{std::move(child)};
    auto children = UnaryLike<Expression>::prepare_children(access, pins);
    if (const auto *type = std::get_if<duckdb::LogicalType>(&target); type && !type->IsComplete())
        throw std::invalid_argument("UpCast requires a complete concrete native target");
    auto native = qualify_native(std::move(target));
    Fields fields(std::make_tuple(std::move(native), std::move(path)));
    return {{std::move(origin), std::move(children), std::move(fields)}, std::move(pins)};
}
duckdb::LogicalType UpCast::data_type() const {
    if (const auto *type = std::get_if<duckdb::LogicalType>(&target())) return *type;
    throw std::logic_error("UpCast general decimal target requires native default-type adaptation");
}
std::string UpCast::arg_string(size_t) const {
    std::string result = general_decimal_target() ? "DecimalType" : data_type().ToString();
    for (const auto &part : walked_type_path()) result += ", " + quote_json(part);
    return result;
}
std::string UpCast::code_arguments() const {
    std::string path = "[";
    for (const auto &part : walked_type_path()) { if (path.size() > 1) path += ','; path += quote_json(part); }
    return child()->as_code() + ',' + quote_json(general_decimal_target() ? "DecimalType" : data_type().ToString()) + ',' + path + ']';
}
Expression::JsonFields UpCast::json_fields() const {
    std::string path = "[";
    for (const auto &part : walked_type_path()) { if (path.size() > 1) path += ','; path += quote_json(part); }
    return {{"target", quote_json(general_decimal_target() ? "DecimalType" : data_type().ToString())}, {"walkedTypePath", path + ']'}};
}
Expression::Ptr UpCast::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<UpCast>::make(access, children.at(0), target(), walked_type_path());
}
bool UpCast::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const UpCast &>(expression);
    return general_decimal_target() == other.general_decimal_target() && walked_type_path() == other.walked_type_path() &&
        (general_decimal_target() || data_type().EqualsIncludingCollation(other.data_type()));
}
size_t UpCast::parameter_hash() const {
    size_t hash = general_decimal_target() ? 0xdec : data_type().Hash();
    for (const auto &part : walked_type_path()) combine(hash, std::hash<std::string>{}(part));
    return hash;
}
bool NativeCastBinding::operator==(const NativeCastBinding &other) const {
    return source_type.EqualsIncludingCollation(other.source_type) && target_type.EqualsIncludingCollation(other.target_type) &&
        mode == other.mode && consistent == other.consistent && volatile_expression == other.volatile_expression &&
        can_throw == other.can_throw && null_intolerant == other.null_intolerant && identity == other.identity &&
        safe_numeric_widening == other.safe_numeric_widening;
}
size_t NativeCastBinding::hash_code() const {
    size_t hash = source_type.Hash();
    combine(hash, target_type.Hash()); combine(hash, static_cast<size_t>(mode));
    combine(hash, consistent); combine(hash, volatile_expression); combine(hash, can_throw); combine(hash, null_intolerant); combine(hash, identity); combine(hash, safe_numeric_widening);
    return hash;
}
Cast::Prepared Cast::prepare(execution::PlanningOwnerAccess &access, Ptr child, duckdb::LogicalType target,
    CastMode mode, std::optional<NativeCastBinding> binding, TypeAnnotationsPtr annotations) {
    auto origin = capture_origin();
    Children pins{std::move(child)};
    auto children = UnaryLike<Expression>::prepare_children(access, pins);
    validate_type_annotations(target, annotations);
    if (mode != CastMode::Native && mode != CastMode::Try) throw std::invalid_argument("invalid native cast mode");
    auto context = prepare_query_context(mode != CastMode::Try);
    auto native_type = qualify_native(std::move(target));
    auto native_annotations = qualify_native(std::move(annotations));
    std::optional<QualifiedNative<NativeCastBinding>> native;
    if (binding) native.emplace(qualify_native(std::move(*binding)));
    Fields fields(std::make_tuple(std::move(native_type), std::move(native_annotations), mode, std::move(native)));
    return {{std::move(origin), std::move(children), std::move(context), std::move(fields)}, std::move(pins)};
}
bool Cast::binding_matches_input() const {
    return child()->resolved() && native_binding() && native_binding()->mode == mode() &&
        native_binding()->source_type.EqualsIncludingCollation(child()->data_type()) && native_binding()->target_type.EqualsIncludingCollation(data_type());
}
TypeCheckResult Cast::check_input_data_types() const {
    if (!data_type().IsComplete()) return {TypeCheckResult::Kind::Failure, "Cast requires a complete native target type", {}};
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "Cast requires native binding for its current input, target and mode", {}};
    return {};
}
bool Cast::foldable() const {
    return binding_matches_input() && native_binding()->consistent && !native_binding()->volatile_expression && child()->foldable();
}
bool Cast::deterministic() const {
    return binding_matches_input() && native_binding()->consistent && !native_binding()->volatile_expression && child()->deterministic();
}
bool Cast::throwable() const { return !binding_matches_input() || native_binding()->can_throw || child()->throwable(); }
bool Cast::null_intolerant() const { return binding_matches_input() && native_binding()->null_intolerant; }
execution::PlanningBorrow<const Cast> Cast::with_native_binding(NativeCastBinding binding) const {
    auto access = execution::CurrentAccess::get();
    auto replacement = CurrentOrigin::with_origin(origin(), [&] { return NodeFactory<Cast>::make(access, child(), data_type(), mode(), std::move(binding), type_annotations()); });
    replacement->copy_tags_from(*this);
    return replacement;
}
execution::PlanningBorrow<const Cast> Cast::with_target_annotations(TypeAnnotationsPtr annotations) const {
    auto access = execution::CurrentAccess::get();
    auto replacement = CurrentOrigin::with_origin(origin(), [&] { return NodeFactory<Cast>::make(access, child(), data_type(), mode(), native_binding(), std::move(annotations)); });
    replacement->copy_tags_from(*this); return replacement;
}
bool Cast::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const Cast &>(expression);
    return data_type().EqualsIncludingCollation(other.data_type()) && mode() == other.mode() && native_binding() == other.native_binding() && same_type_annotations(type_annotations(), other.type_annotations());
}
size_t Cast::parameter_hash() const {
    size_t hash = data_type().Hash(); combine(hash, type_annotations_hash(type_annotations())); combine(hash, static_cast<size_t>(mode()));
    combine(hash, native_binding().has_value()); if (native_binding()) combine(hash, native_binding()->hash_code());
    return hash;
}
Expression::Ptr Cast::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("Cast arity");
    return NodeFactory<Cast>::make(access, children[0], data_type(), mode(), native_binding(), type_annotations());
}
std::string Cast::sql() const { return std::string(is_try_cast() ? "TRY_CAST(" : "CAST(") + child()->sql() + " AS " + data_type().ToString() + ')'; }
std::string Cast::arg_string(size_t fields) const { return child()->simple_string(fields) + " as " + data_type().ToString(); }
std::string Cast::code_arguments() const {
    return child()->as_code() + ',' + quote_json(data_type().ToString()) + ',' + (is_try_cast() ? "Try" : "Native");
}
AnyTreeNode::JsonFields Cast::json_fields() const {
    return {{"child", child()->to_json()}, {"dataType", quote_json(data_type().ToString())},
        {"evalMode", quote_json(is_try_cast() ? "Try" : "Native")}, {"nativeBound", binding_matches_input() ? "true" : "false"}};
}
} // namespace cspark::catalyst
