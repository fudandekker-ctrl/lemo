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
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
#include <limits>

namespace lemo::catalyst {
namespace {
std::string native_field_name(const duckdb::LogicalType &type, duckdb::idx_t ordinal) {
    return duckdb::StructType::IsUnnamed(type) ? duckdb::TupleType::GetChildName(ordinal) :
        duckdb::StructType::GetChildName(type, ordinal).GetIdentifierName();
}
int32_t find_field(const duckdb::LogicalType &type, const std::string &name, const ExtractValue::Resolver &resolver, const TypeAnnotationsPtr &annotations = {}) {
    validate_type_annotations(type, annotations);
    const auto count = duckdb::StructType::GetChildCount(type);
    if (count > static_cast<duckdb::idx_t>(std::numeric_limits<int32_t>::max())) throw std::invalid_argument("Struct field count exceeds ordinal range");
    int32_t ordinal = -1;
    size_t appearances = 0;
    std::string fields;
    for (duckdb::idx_t i = 0; i < count; ++i) {
        auto field_name = annotations ? annotations->fields().at(i).name : native_field_name(type, i);
        if (i) fields += ", ";
        fields += quote_resolution_name({field_name});
        if (resolver(field_name, name)) { if (ordinal < 0) ordinal = static_cast<int32_t>(i); ++appearances; }
    }
    if (ordinal < 0) throw NameResolutionError("FIELD_NOT_FOUND", "42704", {{"fieldName", quote_resolution_name({name})}, {"fields", fields}});
    if (appearances > 1) throw NameResolutionError("AMBIGUOUS_REFERENCE_TO_FIELDS", "42000", {{"field", quote_resolution_name({name})}, {"count", std::to_string(appearances)}});
    return ordinal;
}
}
Expression::Ptr ExtractValue::apply(const Expression::Ptr &child, const Expression::Ptr &extraction, const Resolver &resolver, bool array_fail_on_error, TypeAnnotationsPtr array_element_annotations) {
    auto access = execution::CurrentAccess::get();
    if (!child || !extraction || !resolver) throw std::invalid_argument("missing ExtractValue input/resolver");
    const auto type = child->data_type();
    const auto literal = access.cast<const Literal>(extraction);
    const bool string_literal = literal && !literal->nullable() && literal->data_type().id() == duckdb::LogicalTypeId::VARCHAR;
    if (duckdb::StructType::IsStruct(type)) {
        if (!string_literal) throw NameResolutionError("INVALID_EXTRACT_FIELD_TYPE", "42000", {{"extraction", extraction->sql()}});
        auto name = literal->value().GetValue<std::string>();
        const auto ordinal = find_field(type, name, resolver, child->type_annotations());
        return NodeFactory<GetStructField>::make(access, child, ordinal, std::move(name));
    }
    if (type.id() == duckdb::LogicalTypeId::LIST || type.id() == duckdb::LogicalTypeId::ARRAY) {
        const auto element = type.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type) : duckdb::ArrayType::GetChildType(type);
        if (duckdb::StructType::IsStruct(element) && string_literal) {
            auto name = literal->value().GetValue<std::string>();
            const auto annotations = child->type_annotations();
            validate_type_annotations(type, annotations);
            // A structure-to-array path rewrite can carry its already known
            // element schema explicitly. It never invents missing metadata or
            // overrides known facts on the native input.
            validate_type_annotations(element, array_element_annotations);
            const auto element_annotations = annotations && annotations->children()[0] ? annotations->children()[0] : array_element_annotations;
            if (!element_annotations) throw std::logic_error("array struct field metadata is unknown");
            const auto ordinal = find_field(element, name, resolver, element_annotations);
            auto field = element_annotations->fields().at(static_cast<size_t>(ordinal));
            const bool contains_null = (!annotations || annotations->contains_null().value_or(true)) || field.nullable;
            return NodeFactory<GetArrayStructFields>::make(access, child, std::move(field), ordinal,
                static_cast<int32_t>(duckdb::StructType::GetChildCount(element)), contains_null);
        }
        return NodeFactory<GetArrayItem>::make(access, child, extraction, array_fail_on_error);
    }
    if (type.id() == duckdb::LogicalTypeId::MAP) return NodeFactory<GetMapValue>::make(access, child, extraction);
    throw NameResolutionError("INVALID_EXTRACT_BASE_FIELD_TYPE", "42000", {{"base", child->sql()}, {"other", type.ToString()}});
}
duckdb::LogicalType GetStructField::child_schema() const {
    std::call_once(schema_once_, [&] {
        auto type = child()->data_type();
        if (!duckdb::StructType::IsStruct(type)) throw std::invalid_argument("GetStructField requires a native STRUCT/TUPLE child");
        fields_.get<2>().emplace(qualify_native(std::move(type)));
    });
    return fields_.get<2>()->get();
}
duckdb::LogicalType GetStructField::data_type() const {
    auto type = child_schema();
    if (this->ordinal() < 0 || static_cast<duckdb::idx_t>(this->ordinal()) >= duckdb::StructType::GetChildCount(type))
        throw std::out_of_range("GetStructField ordinal outside child schema");
    return duckdb::StructType::GetChildType(type, static_cast<duckdb::idx_t>(this->ordinal()));
}
TypeAnnotationsPtr GetStructField::type_annotations() const {
    data_type(); const auto annotations = child()->type_annotations();
    validate_type_annotations(child_schema(), annotations);
    return annotations ? annotations->fields().at(static_cast<size_t>(this->ordinal())).type_annotations : TypeAnnotationsPtr{};
}
Metadata GetStructField::metadata() const {
    data_type(); const auto annotations = child()->type_annotations();
    validate_type_annotations(child_schema(), annotations);
    if (!annotations) throw std::logic_error("struct field metadata is unknown");
    return annotations->fields().at(static_cast<size_t>(this->ordinal())).metadata;
}
bool GetStructField::field_nullable() const {
    data_type(); const auto annotations = child()->type_annotations();
    validate_type_annotations(child_schema(), annotations);
    return !annotations || annotations->fields().at(static_cast<size_t>(this->ordinal())).nullable;
}
TypeAnnotationsPtr GetArrayItem::type_annotations() const {
    data_type(); const auto annotations = child()->type_annotations(); validate_type_annotations(child()->data_type(), annotations);
    return annotations ? annotations->children().at(0) : TypeAnnotationsPtr{};
}
TypeAnnotationsPtr GetMapValue::type_annotations() const {
    data_type(); const auto annotations = child()->type_annotations(); validate_type_annotations(child()->data_type(), annotations);
    return annotations ? annotations->children().at(1) : TypeAnnotationsPtr{};
}
std::string GetStructField::extract_field_name() const {
    if (this->name()) return *this->name();
    data_type();
    auto schema = child_schema();
    const auto annotations = child()->type_annotations();
    validate_type_annotations(schema, annotations);
    if (annotations) return annotations->fields().at(static_cast<size_t>(this->ordinal())).name;
    const auto ordinal = static_cast<duckdb::idx_t>(this->ordinal());
    return duckdb::StructType::IsUnnamed(schema) ? duckdb::TupleType::GetChildName(ordinal) :
        duckdb::StructType::GetChildName(schema, ordinal).GetIdentifierName();
}
bool GetStructField::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const GetStructField &>(expression);
    return this->ordinal() == other.ordinal() && this->name() == other.name();
}
size_t GetStructField::parameter_hash() const {
    auto hash = std::hash<int32_t>{}(this->ordinal());
    return hash ^ ((this->name() ? std::hash<std::string>{}(*this->name()) : 0) << 1) ^ static_cast<size_t>(this->name().has_value());
}
Expression::Ptr GetStructField::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("GetStructField arity");
    return NodeFactory<GetStructField>::make(access, children[0], this->ordinal(), this->name());
}
Expression::Ptr GetStructField::compute_canonicalized() const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<GetStructField>::make(access, child()->canonicalized(), this->ordinal());
}
std::string GetStructField::arg_string(int32_t fields) const {
    const auto field = this->name() ? *this->name() : resolved() ? extract_field_name() : "_" + std::to_string(this->ordinal());
    return child()->simple_string(fields) + '.' + field;
}
std::string GetStructField::code_arguments() const {
    return child()->as_code() + ',' + std::to_string(this->ordinal()) + ',' + (this->name() ? quote_json(*this->name()) : "None");
}
AnyTreeNode::JsonFields GetStructField::json_fields() const {
    return {{"child", child()->to_json()}, {"ordinal", std::to_string(this->ordinal())}, {"name", this->name() ? quote_json(*this->name()) : "null"}};
}
std::string GetStructField::sql() const {
    std::string field = "`";
    for (char c : extract_field_name()) { field += c; if (c == '`') field += c; }
    return child()->sql() + '.' + field + '`';
}
TypeCheckResult GetArrayStructFields::check_input_data_types() const {
    const auto failure = [](const char *message) {
        return TypeCheckResult{TypeCheckResult::Kind::DataTypeMismatch, message, {}};
    };
    const auto type = child()->data_type();
    if (type.id() != duckdb::LogicalTypeId::LIST && type.id() != duckdb::LogicalTypeId::ARRAY)
        return failure("GetArrayStructFields requires a native LIST/ARRAY child");
    const auto element = type.id() == duckdb::LogicalTypeId::LIST ?
        duckdb::ListType::GetChildType(type) : duckdb::ArrayType::GetChildType(type);
    if (!duckdb::StructType::IsStruct(element))
        return failure("GetArrayStructFields requires STRUCT/TUPLE elements");
    const auto count = duckdb::StructType::GetChildCount(element);
    if (ordinal() < 0 || static_cast<duckdb::idx_t>(ordinal()) >= count)
        return failure("GetArrayStructFields ordinal outside element schema");
    if (num_fields() < 0 || static_cast<duckdb::idx_t>(num_fields()) != count)
        return failure("GetArrayStructFields numFields differs from element schema");
    if (!field().data_type.EqualsIncludingCollation(duckdb::StructType::GetChildType(element, ordinal())))
        return failure("GetArrayStructFields field type differs from element schema");
    const auto facts = child()->type_annotations();
    validate_type_annotations(type, facts);
    validate_type_annotations(field().data_type, field().type_annotations);
    const auto element_facts = facts ? facts->children().at(0) : TypeAnnotationsPtr{};
    if (element_facts) {
        const auto &actual = element_facts->fields().at(static_cast<size_t>(ordinal()));
        // Display names may preserve query spelling, and missing annotations
        // remain conservative. A declared NOT NULL or nested schema proof must
        // not contradict the actual positional input facts.
        if ((!field().nullable && actual.nullable) ||
                (field().type_annotations && !same_type_annotations(field().type_annotations, actual.type_annotations)))
            return failure("GetArrayStructFields field annotations differ from element schema");
    }
    if (!contains_null() && (!facts || facts->contains_null().value_or(true) || field().nullable))
        return failure("GetArrayStructFields cannot discard possible NULL elements or fields");
    return {};
}
bool GetArrayStructFields::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const GetArrayStructFields &>(expression);
    return this->field() == other.field() && this->ordinal() == other.ordinal() && this->num_fields() == other.num_fields() && this->contains_null() == other.contains_null();
}
size_t GetArrayStructFields::parameter_hash() const {
    auto hash = this->field().hash_code();
    const auto combine = [&](size_t value) { hash ^= value + 0x9e3779b9 + (hash << 6) + (hash >> 2); };
    combine(std::hash<int32_t>{}(this->ordinal())); combine(std::hash<int32_t>{}(this->num_fields())); combine(static_cast<size_t>(this->contains_null()));
    return hash;
}
Expression::Ptr GetArrayStructFields::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("GetArrayStructFields arity");
    return NodeFactory<GetArrayStructFields>::make(access, children[0], this->field(), this->ordinal(), this->num_fields(), this->contains_null());
}
std::string GetArrayStructFields::arg_string(int32_t fields) const { return child()->simple_string(fields) + '.' + this->field().name; }
std::string GetArrayStructFields::code_arguments() const {
    return child()->as_code() + ',' + quote_json(this->field().name) + ',' + quote_json(this->field().data_type.ToString()) + ',' +
        std::to_string(this->ordinal()) + ',' + std::to_string(this->num_fields()) + ',' + (this->contains_null() ? "true" : "false");
}
AnyTreeNode::JsonFields GetArrayStructFields::json_fields() const {
    return {{"child", child()->to_json()}, {"fieldName", quote_json(this->field().name)}, {"fieldType", quote_json(this->field().data_type.ToString())},
        {"fieldNullable", this->field().nullable ? "true" : "false"}, {"ordinal", std::to_string(this->ordinal())},
        {"numFields", std::to_string(this->num_fields())}, {"containsNull", this->contains_null() ? "true" : "false"}};
}
std::string GetArrayStructFields::sql() const {
    std::string field = "`";
    for (char c : this->field().name) { field += c; if (c == '`') field += c; }
    return child()->sql() + '.' + field + '`';
}
duckdb::LogicalType GetArrayItem::data_type() const {
    const auto type = child()->data_type();
    if (type.id() == duckdb::LogicalTypeId::LIST) return duckdb::ListType::GetChildType(type);
    if (type.id() == duckdb::LogicalTypeId::ARRAY) return duckdb::ArrayType::GetChildType(type);
    throw std::invalid_argument("GetArrayItem requires a native LIST/ARRAY child");
}
bool GetArrayItem::same_parameters(const Expression &other) const {
    return this->fail_on_error() == static_cast<const GetArrayItem &>(other).fail_on_error();
}
Expression::Ptr GetArrayItem::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != 2) throw std::invalid_argument("GetArrayItem arity");
    return NodeFactory<GetArrayItem>::make(access, children[0], children[1], this->fail_on_error());
}
std::string GetArrayItem::arg_string(int32_t fields) const { return child()->simple_string(fields) + '[' + this->ordinal()->simple_string(fields) + ']'; }
std::string GetArrayItem::code_arguments() const {
    return child()->as_code() + ',' + this->ordinal()->as_code() + ',' + (this->fail_on_error() ? "true" : "false");
}
AnyTreeNode::JsonFields GetArrayItem::json_fields() const {
    return {{"child", child()->to_json()}, {"ordinal", this->ordinal()->to_json()}, {"failOnError", this->fail_on_error() ? "true" : "false"}};
}
duckdb::LogicalType GetMapValue::key_type() const {
    const auto type = child()->data_type();
    if (type.id() != duckdb::LogicalTypeId::MAP) throw std::invalid_argument("GetMapValue requires a native MAP child");
    return duckdb::MapType::KeyType(type);
}
duckdb::LogicalType GetMapValue::data_type() const {
    key_type();
    return duckdb::MapType::ValueType(child()->data_type());
}
Expression::Ptr GetMapValue::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != 2) throw std::invalid_argument("GetMapValue arity");
    return NodeFactory<GetMapValue>::make(access, children[0], children[1]);
}
std::string GetMapValue::arg_string(int32_t fields) const { return child()->simple_string(fields) + '[' + key()->simple_string(fields) + ']'; }
std::string GetMapValue::code_arguments() const { return child()->as_code() + ',' + key()->as_code(); }
AnyTreeNode::JsonFields GetMapValue::json_fields() const { return {{"child", child()->to_json()}, {"key", key()->to_json()}}; }
} // namespace lemo::catalyst
