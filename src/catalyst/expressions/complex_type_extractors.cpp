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
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
#include <limits>

namespace cspark::catalyst {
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
    if (!child || !extraction || !resolver) throw std::invalid_argument("missing ExtractValue input/resolver");
    const auto type = child->data_type();
    const auto literal = std::dynamic_pointer_cast<const Literal>(extraction);
    const bool string_literal = literal && !literal->nullable() && literal->data_type().id() == duckdb::LogicalTypeId::VARCHAR;
    if (duckdb::StructType::IsStruct(type)) {
        if (!string_literal) throw NameResolutionError("INVALID_EXTRACT_FIELD_TYPE", "42000", {{"extraction", extraction->sql()}});
        auto name = literal->value().GetValue<std::string>();
        const auto ordinal = find_field(type, name, resolver, child->type_annotations());
        return std::make_shared<GetStructField>(child, ordinal, std::move(name));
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
            return std::make_shared<GetArrayStructFields>(child, std::move(field), ordinal,
                static_cast<int32_t>(duckdb::StructType::GetChildCount(element)), contains_null);
        }
        return std::make_shared<GetArrayItem>(child, extraction, array_fail_on_error);
    }
    if (type.id() == duckdb::LogicalTypeId::MAP) return std::make_shared<GetMapValue>(child, extraction);
    throw NameResolutionError("INVALID_EXTRACT_BASE_FIELD_TYPE", "42000", {{"base", child->sql()}, {"other", type.ToString()}});
}
duckdb::LogicalType GetStructField::child_schema() const {
    std::call_once(schema_once_, [&] {
        auto type = child()->data_type();
        if (!duckdb::StructType::IsStruct(type)) throw std::invalid_argument("GetStructField requires a native STRUCT/TUPLE child");
        schema_ = std::make_unique<duckdb::LogicalType>(std::move(type));
    });
    return *schema_;
}
duckdb::LogicalType GetStructField::data_type() const {
    auto type = child_schema();
    if (ordinal_ < 0 || static_cast<duckdb::idx_t>(ordinal_) >= duckdb::StructType::GetChildCount(type))
        throw std::out_of_range("GetStructField ordinal outside child schema");
    return duckdb::StructType::GetChildType(type, static_cast<duckdb::idx_t>(ordinal_));
}
TypeAnnotationsPtr GetStructField::type_annotations() const {
    data_type(); const auto annotations = child()->type_annotations();
    validate_type_annotations(child_schema(), annotations);
    return annotations ? annotations->fields().at(static_cast<size_t>(ordinal_)).type_annotations : TypeAnnotationsPtr{};
}
Metadata GetStructField::metadata() const {
    data_type(); const auto annotations = child()->type_annotations();
    validate_type_annotations(child_schema(), annotations);
    if (!annotations) throw std::logic_error("struct field metadata is unknown");
    return annotations->fields().at(static_cast<size_t>(ordinal_)).metadata;
}
bool GetStructField::field_nullable() const {
    data_type(); const auto annotations = child()->type_annotations();
    validate_type_annotations(child_schema(), annotations);
    return !annotations || annotations->fields().at(static_cast<size_t>(ordinal_)).nullable;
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
    if (name_) return *name_;
    data_type();
    auto schema = child_schema();
    const auto annotations = child()->type_annotations();
    validate_type_annotations(schema, annotations);
    if (annotations) return annotations->fields().at(static_cast<size_t>(ordinal_)).name;
    const auto ordinal = static_cast<duckdb::idx_t>(ordinal_);
    return duckdb::StructType::IsUnnamed(schema) ? duckdb::TupleType::GetChildName(ordinal) :
        duckdb::StructType::GetChildName(schema, ordinal).GetIdentifierName();
}
bool GetStructField::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const GetStructField &>(expression);
    return ordinal_ == other.ordinal_ && name_ == other.name_;
}
size_t GetStructField::parameter_hash() const {
    auto hash = std::hash<int32_t>{}(ordinal_);
    return hash ^ ((name_ ? std::hash<std::string>{}(*name_) : 0) << 1) ^ static_cast<size_t>(name_.has_value());
}
Expression::Ptr GetStructField::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("GetStructField arity");
    return std::make_shared<GetStructField>(children[0], ordinal_, name_);
}
Expression::Ptr GetStructField::compute_canonicalized() const {
    return std::make_shared<GetStructField>(child()->canonicalized(), ordinal_);
}
std::string GetStructField::arg_string(size_t fields) const {
    const auto field = name_ ? *name_ : resolved() ? extract_field_name() : "_" + std::to_string(ordinal_);
    return child()->simple_string(fields) + '.' + field;
}
std::string GetStructField::code_arguments() const {
    return child()->as_code() + ',' + std::to_string(ordinal_) + ',' + (name_ ? quote_json(*name_) : "None");
}
AnyTreeNode::JsonFields GetStructField::json_fields() const {
    return {{"child", child()->to_json()}, {"ordinal", std::to_string(ordinal_)}, {"name", name_ ? quote_json(*name_) : "null"}};
}
std::string GetStructField::sql() const {
    std::string field = "`";
    for (char c : extract_field_name()) { field += c; if (c == '`') field += c; }
    return child()->sql() + '.' + field + '`';
}
bool GetArrayStructFields::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const GetArrayStructFields &>(expression);
    return field_ == other.field_ && ordinal_ == other.ordinal_ && num_fields_ == other.num_fields_ && contains_null_ == other.contains_null_;
}
size_t GetArrayStructFields::parameter_hash() const {
    auto hash = field_.hash_code();
    const auto combine = [&](size_t value) { hash ^= value + 0x9e3779b9 + (hash << 6) + (hash >> 2); };
    combine(std::hash<int32_t>{}(ordinal_)); combine(std::hash<int32_t>{}(num_fields_)); combine(static_cast<size_t>(contains_null_));
    return hash;
}
Expression::Ptr GetArrayStructFields::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("GetArrayStructFields arity");
    return std::make_shared<GetArrayStructFields>(children[0], field_, ordinal_, num_fields_, contains_null_);
}
std::string GetArrayStructFields::arg_string(size_t fields) const { return child()->simple_string(fields) + '.' + field_.name; }
std::string GetArrayStructFields::code_arguments() const {
    return child()->as_code() + ',' + quote_json(field_.name) + ',' + quote_json(field_.data_type.ToString()) + ',' +
        std::to_string(ordinal_) + ',' + std::to_string(num_fields_) + ',' + (contains_null_ ? "true" : "false");
}
AnyTreeNode::JsonFields GetArrayStructFields::json_fields() const {
    return {{"child", child()->to_json()}, {"fieldName", quote_json(field_.name)}, {"fieldType", quote_json(field_.data_type.ToString())},
        {"fieldNullable", field_.nullable ? "true" : "false"}, {"ordinal", std::to_string(ordinal_)},
        {"numFields", std::to_string(num_fields_)}, {"containsNull", contains_null_ ? "true" : "false"}};
}
std::string GetArrayStructFields::sql() const {
    std::string field = "`";
    for (char c : field_.name) { field += c; if (c == '`') field += c; }
    return child()->sql() + '.' + field + '`';
}
duckdb::LogicalType GetArrayItem::data_type() const {
    const auto type = child()->data_type();
    if (type.id() == duckdb::LogicalTypeId::LIST) return duckdb::ListType::GetChildType(type);
    if (type.id() == duckdb::LogicalTypeId::ARRAY) return duckdb::ArrayType::GetChildType(type);
    throw std::invalid_argument("GetArrayItem requires a native LIST/ARRAY child");
}
bool GetArrayItem::same_parameters(const Expression &other) const {
    return fail_on_error_ == static_cast<const GetArrayItem &>(other).fail_on_error_;
}
Expression::Ptr GetArrayItem::copy_with_children(Children children) const {
    if (children.size() != 2) throw std::invalid_argument("GetArrayItem arity");
    return std::make_shared<GetArrayItem>(children[0], children[1], fail_on_error_);
}
std::string GetArrayItem::arg_string(size_t fields) const { return child()->simple_string(fields) + '[' + ordinal()->simple_string(fields) + ']'; }
std::string GetArrayItem::code_arguments() const {
    return child()->as_code() + ',' + ordinal()->as_code() + ',' + (fail_on_error_ ? "true" : "false");
}
AnyTreeNode::JsonFields GetArrayItem::json_fields() const {
    return {{"child", child()->to_json()}, {"ordinal", ordinal()->to_json()}, {"failOnError", fail_on_error_ ? "true" : "false"}};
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
    if (children.size() != 2) throw std::invalid_argument("GetMapValue arity");
    return std::make_shared<GetMapValue>(children[0], children[1]);
}
std::string GetMapValue::arg_string(size_t fields) const { return child()->simple_string(fields) + '[' + key()->simple_string(fields) + ']'; }
std::string GetMapValue::code_arguments() const { return child()->as_code() + ',' + key()->as_code(); }
AnyTreeNode::JsonFields GetMapValue::json_fields() const { return {{"child", child()->to_json()}, {"key", key()->to_json()}}; }
} // namespace cspark::catalyst
