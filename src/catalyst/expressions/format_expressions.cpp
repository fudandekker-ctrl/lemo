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
#include "lemo/catalyst/expressions/format_expressions.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
namespace lemo::catalyst {
FormatExpression::PreparedBase FormatExpression::prepare_base(PlanningOwnerAccess &access, AnnotatedType schema,
        FormatOptions options, Ptr child, std::optional<std::string> zone, std::optional<AnnotatedType> required,
        bool duplicates, Definition definition) {
    auto origin = capture_origin();
    auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
    std::optional<QualifiedNative<AnnotatedType>> stored_required;
    if (required) stored_required.emplace(qualify_native(std::move(*required)));
    return {std::move(origin), std::move(children), Fields(std::make_tuple(qualify_native(std::move(schema)),
        std::move(options), std::move(zone), std::move(stored_required), duplicates, access.member(definition)))};
}
AnnotatedType FormatExpression::result_type() const {
    if (kind() == FormatExpressionKind::StructsToJson) return AnnotatedType(duckdb::LogicalType::VARCHAR);
    const auto &type = required_schema() ? required_schema()->get() : schema();
    return AnnotatedType(type.native_type, type.annotations ? type.annotations->as_nullable() : nullptr);
}
bool FormatExpression::binding_matches_input() const {
    const auto native = function();
    if (!native || native->kind() != kind() || !(native->schema() == schema()) || native->options() != options() ||
        native->time_zone_id() != time_zone_id() || native->variant_allow_duplicate_keys() != variant_allow_duplicate_keys() ||
        native->required_schema().has_value() != required_schema().has_value() || !child()->resolved()) return false;
    if (required_schema() && !(*native->required_schema() == required_schema()->get())) return false;
    const auto inputs = native->input_types();
    return inputs.size() == 1 && inputs[0] == AnnotatedType(child()->data_type(), child()->type_annotations()) &&
        native->result_type() == result_type();
}
TypeCheckResult FormatExpression::check_input_data_types() const {
    if (kind() != FormatExpressionKind::StructsToJson && child()->data_type().id() != duckdb::LogicalTypeId::VARCHAR)
        return {TypeCheckResult::Kind::Failure, "format parser requires native string input", {}};
    if (kind() == FormatExpressionKind::CsvToStructs && schema().native_type.id() != duckdb::LogicalTypeId::STRUCT)
        return {TypeCheckResult::Kind::Failure, "CsvToStructs requires STRUCT schema", {}};
    return binding_matches_input() ? TypeCheckResult{} : TypeCheckResult{TypeCheckResult::Kind::Failure,
        "format expression requires a matching native definition", {}};
}
bool FormatExpression::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const FormatExpression &>(expression);
    if (kind() != other.kind() || !(schema() == other.schema()) || options() != other.options() ||
        time_zone_id() != other.time_zone_id() || variant_allow_duplicate_keys() != other.variant_allow_duplicate_keys() ||
        required_schema().has_value() != other.required_schema().has_value()) return false;
    if (required_schema() && !(required_schema()->get() == other.required_schema()->get())) return false;
    return function() && other.function() ? function()->equals(*other.function()) : !function() && !other.function();
}
size_t FormatExpression::parameter_hash() const {
    size_t hash = schema().native_type.Hash() ^ type_annotations_hash(schema().annotations) ^ static_cast<size_t>(kind());
    const auto combine = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
    for (const auto &option : options()) { combine(std::hash<std::string>{}(option.first)); combine(std::hash<std::string>{}(option.second)); }
    if (time_zone_id()) combine(std::hash<std::string>{}(*time_zone_id()));
    if (required_schema()) { combine(required_schema()->get().native_type.Hash()); combine(type_annotations_hash(required_schema()->get().annotations)); }
    combine(variant_allow_duplicate_keys());
    if (function()) combine(function()->hash_code());
    return hash;
}
AnyTreeNode::JsonFields FormatExpression::json_fields() const {
    return {{"schema", quote_json(schema().native_type.ToString())}, {"child", child()->to_json()},
        {"nativeBound", binding_matches_input() ? "true" : "false"}};
}
} // namespace lemo::catalyst
