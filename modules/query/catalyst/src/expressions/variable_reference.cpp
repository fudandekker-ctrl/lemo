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
// Spark 4.0.1 VariableReference.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/expressions/variable_reference.hpp"
namespace lemo::catalyst {
namespace {
std::string quote_if_needed(const std::string &part) {
    const auto letter = [](unsigned char c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'; };
    bool valid = !part.empty() && letter(part[0]);
    for (unsigned char c : part) valid = valid && (letter(c) || (c >= '0' && c <= '9'));
    if (valid) return part;
    std::string result = "`";
    for (char c : part) { result += c; if (c == '`') result += c; }
    return result + '`';
}
}
VariableReference::GCArgs VariableReference::prepare(PlanningOwnerAccess &access, std::vector<std::string> original,
        PlanningBorrow<const CatalogPlugin> catalog, std::shared_ptr<const Identifier> identifier, VariableDefinition definition, bool can_fold) {
    if (!catalog || !identifier || !definition.identifier || !definition.current_value)
        throw std::invalid_argument("VariableReference requires catalog, identifier and complete variable definition");
    return {capture_origin(), prepare_children(access, {}), Fields(std::make_tuple(std::move(original), access.member(catalog),
        qualify_native(std::move(identifier)), FieldCodec<VariableDefinition>::store(access, definition), can_fold))};
}
std::string VariableReference::to_string() const {
    std::string name = quote_if_needed(catalog()->name());
    for (const auto &part : identifier()->name_space()) name += '.' + quote_if_needed(part);
    name += '.' + quote_if_needed(identifier()->name());
    return pretty_name() + '(' + name + '=' + var_def().current_value->sql() + ')';
}
AnyTreeNode::JsonFields VariableReference::json_fields() const {
    std::string parts = "[";
    for (const auto &part : original_name_parts()) { if (parts.size() > 1) parts += ','; parts += quote_json(part); }
    return {{"originalNameParts", parts + ']'}, {"identifier", quote_json(identifier()->to_string())},
        {"currentValue", var_def().current_value->to_json()}, {"canFold", can_fold() ? "true" : "false"}};
}
Expression::Ptr VariableReference::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("VariableReference is a leaf expression");
    auto access = CurrentAccess::get();
    return NodeFactory<VariableReference>::make(access, original_name_parts(), catalog(), identifier(), var_def(), can_fold());
}
bool VariableReference::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const VariableReference &>(expression);
    const auto definition = var_def(), other_definition = other.var_def();
    return original_name_parts() == other.original_name_parts() && CurrentAccess::get().same_identity(catalog(), other.catalog()) &&
        identifier()->equals(*other.identifier()) && definition.identifier->equals(*other_definition.identifier) &&
        definition.default_value_sql == other_definition.default_value_sql && definition.current_value->fast_equals(*other_definition.current_value) &&
        can_fold() == other.can_fold();
}
size_t VariableReference::parameter_hash() const {
    size_t hash = original_name_parts().size();
    for (const auto &part : original_name_parts()) hash = hash * 31U + std::hash<std::string>{}(part);
    hash = hash * 31U + CurrentAccess::get().identity_hash(catalog());
    hash = hash * 31U + identifier()->hash_code();
    const auto definition = var_def();
    hash = hash * 31U + definition.identifier->hash_code();
    hash = hash * 31U + std::hash<std::string>{}(definition.default_value_sql);
    hash = hash * 31U + definition.current_value->hash_code();
    return hash * 31U + size_t(can_fold());
}
} // namespace lemo::catalyst
