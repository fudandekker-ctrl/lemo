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
#include "lemo/catalyst/expressions/metadata_attribute.hpp"

namespace lemo::catalyst {
execution::PlanningBorrow<const AttributeReference> MetadataAttribute::create(std::string name, duckdb::LogicalType type, bool nullable) {
    auto annotations = metadata(name);
    auto access = execution::CurrentAccess::get();
    return NodeFactory<AttributeReference>::make(access, std::move(name), std::move(type), nullable, std::move(annotations));
}
execution::PlanningBorrow<const AttributeReference> MetadataAttribute::unapply(const execution::PlanningBorrow<const AttributeReference> &attribute) {
    return attribute && is_valid(attribute->metadata()) ? attribute : execution::PlanningBorrow<const AttributeReference>{};
}
Metadata MetadataAttribute::metadata(const std::string &name, const Metadata &source) {
    return MetadataBuilder().with_metadata(source).put(metadata_col_attr_key, name).build();
}
namespace {
bool preserved(const Attribute &attribute, const char *key, bool default_value) {
    const auto metadata = attribute.metadata();
    if(!metadata.contains(key))return default_value;
    // Spark Metadata.getBoolean unboxes a stored null to false.
    if(std::holds_alternative<std::monostate>(metadata.entries().at(key).value))return false;
    return metadata.get<bool>(key);
}
}
bool MetadataAttribute::is_preserved_on_delete(const Attribute &attribute) { return preserved(attribute, "__preserve_on_delete", true); }
bool MetadataAttribute::is_preserved_on_update(const Attribute &attribute) { return preserved(attribute, "__preserve_on_update", true); }
bool MetadataAttribute::is_preserved_on_reinsert(const Attribute &attribute) { return preserved(attribute, "__preserve_on_reinsert", false); }
std::optional<std::pair<execution::PlanningBorrow<const AttributeReference>, std::string>>
MetadataAttributeWithLogicalName::unapply(const execution::PlanningBorrow<const AttributeReference> &attribute) {
    if (auto matched = MetadataAttribute::unapply(attribute)) return std::make_pair(matched, matched->metadata().get<std::string>(metadata_col_attr_key));
    return {};
}
Metadata FileSourceMetadataAttribute::metadata(const std::string &name) {
    return MetadataBuilder().with_metadata(MetadataAttribute::metadata(name))
        .put(file_source_metadata_col_attr_key, true).build();
}
bool FileSourceMetadataAttribute::is_valid(const Metadata &value) {
    return MetadataAttribute::is_valid(value) && value.contains(file_source_metadata_col_attr_key) &&
        value.get<bool>(file_source_metadata_col_attr_key);
}
execution::PlanningBorrow<const AttributeReference> FileSourceMetadataAttribute::create(
        std::string name, duckdb::LogicalType type, bool nullable, TypeAnnotationsPtr annotations) {
    const auto facts = metadata(name);
    auto access = execution::CurrentAccess::get();
    const auto attribute = NodeFactory<AttributeReference>::make(access, std::move(name), std::move(type), nullable, facts);
    if (!annotations) return attribute;
    return access.cast<const AttributeReference>(attribute->with_type_annotations(std::move(annotations)));
}
execution::PlanningBorrow<const AttributeReference> FileSourceMetadataAttribute::unapply(
        const execution::PlanningBorrow<const AttributeReference> &attribute) {
    return attribute && is_valid(attribute->metadata()) ? attribute : execution::PlanningBorrow<const AttributeReference>{};
}
bool FileSourceMetadataAttribute::is_supported_type(const duckdb::LogicalType &type) {
    // Map the source's primitive/decimal/binary/string/calendar-interval
    // physical families to native computational types. Complex values and
    // extension types cannot claim the source constant-column capability.
    using Id = duckdb::LogicalTypeId;
    switch (type.id()) {
    case Id::BOOLEAN: case Id::TINYINT: case Id::SMALLINT: case Id::INTEGER: case Id::BIGINT:
    case Id::FLOAT: case Id::DOUBLE: case Id::SQLNULL: case Id::DECIMAL:
    case Id::VARCHAR: case Id::BLOB: case Id::DATE: case Id::INTERVAL:
    case Id::TIMESTAMP: case Id::TIMESTAMP_SEC: case Id::TIMESTAMP_MS: case Id::TIMESTAMP_NS:
    case Id::TIMESTAMP_TZ: case Id::TIMESTAMP_TZ_NS:
        return true;
    default:
        return false;
    }
}
duckdb::LogicalType FileSourceMetadataAttribute::validate_type(const duckdb::LogicalType &type) {
    if (!is_supported_type(type)) throw std::invalid_argument("Unsupported file metadata data type: " + type.ToString());
    return type;
}
namespace {
Metadata remove_file_source_internal_metadata(const Metadata &value) {
    return MetadataBuilder().with_metadata(value).remove(metadata_col_attr_key)
        .remove(FileSourceMetadataAttribute::file_source_metadata_col_attr_key)
        .remove(FileSourceConstantMetadataStructField::file_source_constant_metadata_col_attr_key)
        .remove(FileSourceGeneratedMetadataStructField::file_source_generated_metadata_col_attr_key).build();
}
}
AttributePtr FileSourceMetadataAttribute::cleanup_file_source_metadata_information(AttributePtr attribute) {
    if (!attribute) throw std::invalid_argument("cannot clean a null metadata attribute");
    return attribute->with_metadata(remove_file_source_internal_metadata(attribute->metadata()));
}
StructField FileSourceMetadataAttribute::cleanup_file_source_metadata_information(StructField field) {
    field.metadata = remove_file_source_internal_metadata(field.metadata);
    return field;
}
Metadata FileSourceConstantMetadataStructField::metadata(const std::string &name) {
    return MetadataBuilder().with_metadata(FileSourceMetadataAttribute::metadata(name))
        .put(file_source_constant_metadata_col_attr_key, true).build();
}
bool FileSourceConstantMetadataStructField::is_valid(const duckdb::LogicalType &type, const Metadata &value) {
    return FileSourceMetadataAttribute::is_supported_type(type) && FileSourceMetadataAttribute::is_valid(value) &&
        value.contains(file_source_constant_metadata_col_attr_key) && value.get<bool>(file_source_constant_metadata_col_attr_key);
}
StructField FileSourceConstantMetadataStructField::create(std::string name, duckdb::LogicalType type, bool nullable) {
    auto facts = metadata(name);
    return {std::move(name), FileSourceMetadataAttribute::validate_type(type), nullable, std::move(facts), {}};
}
std::optional<StructField> FileSourceConstantMetadataStructField::unapply(const StructField &field) {
    return is_valid(field.data_type, field.metadata) ? std::optional<StructField>(field) : std::nullopt;
}
execution::PlanningBorrow<const AttributeReference> FileSourceConstantMetadataAttribute::unapply(
        const execution::PlanningBorrow<const AttributeReference> &attribute) {
    return attribute && FileSourceConstantMetadataStructField::is_valid(attribute->data_type(), attribute->metadata()) ?
        attribute : execution::PlanningBorrow<const AttributeReference>{};
}
Metadata FileSourceGeneratedMetadataStructField::metadata(const std::string &name, const std::string &internal_name) {
    return MetadataBuilder().with_metadata(FileSourceMetadataAttribute::metadata(name))
        .put(file_source_generated_metadata_col_attr_key, internal_name).build();
}
bool FileSourceGeneratedMetadataStructField::is_valid(const duckdb::LogicalType &type, const Metadata &value) {
    return FileSourceMetadataAttribute::is_supported_type(type) && FileSourceMetadataAttribute::is_valid(value) &&
        value.contains(file_source_generated_metadata_col_attr_key);
}
std::optional<std::string> FileSourceGeneratedMetadataStructField::get_internal_name_if_valid(
        const duckdb::LogicalType &type, const Metadata &value) {
    if (!is_valid(type, value)) return {};
    return value.get<std::string>(file_source_generated_metadata_col_attr_key);
}
StructField FileSourceGeneratedMetadataStructField::create(std::string name, std::string internal_name,
        duckdb::LogicalType type, bool nullable) {
    auto facts = metadata(name, internal_name);
    return {std::move(name), FileSourceMetadataAttribute::validate_type(type), nullable, std::move(facts), {}};
}
std::optional<std::pair<StructField, std::string>> FileSourceGeneratedMetadataStructField::unapply(const StructField &field) {
    const auto internal_name = get_internal_name_if_valid(field.data_type, field.metadata);
    if (!internal_name) return {};
    return std::make_pair(field, *internal_name);
}
std::optional<std::pair<execution::PlanningBorrow<const AttributeReference>, std::string>>
FileSourceGeneratedMetadataAttribute::unapply(const execution::PlanningBorrow<const AttributeReference> &attribute) {
    if (!attribute) return {};
    const auto name = FileSourceGeneratedMetadataStructField::get_internal_name_if_valid(attribute->data_type(), attribute->metadata());
    if (!name) return {};
    return std::make_pair(attribute, *name);
}
bool MetadataColumnHelper::qualified_access_only() const {
    const auto metadata = attribute_->metadata();
    return is_metadata_col() && metadata.contains(qualified_access_only_key) && metadata.get<bool>(qualified_access_only_key);
}
AttributePtr MetadataColumnHelper::mark_as_qualified_access_only() const {
    return attribute_->with_metadata(MetadataBuilder().with_metadata(attribute_->metadata())
        .put(metadata_col_attr_key, attribute_->name()).put(qualified_access_only_key, true).build());
}
AttributePtr MetadataColumnHelper::mark_as_allow_any_access() const {
    if (!qualified_access_only()) return attribute_;
    return attribute_->with_metadata(MetadataBuilder().with_metadata(attribute_->metadata()).remove(qualified_access_only_key).build());
}
} // namespace lemo::catalyst
