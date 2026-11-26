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
#pragma once
#include "lemo/catalyst/expressions/named_expression.hpp"

namespace lemo::catalyst {
inline constexpr const char *metadata_col_attr_key = "__metadata_col";
inline constexpr const char *qualified_access_only_key = "__qualified_access_only";
class MetadataAttribute {
public:
    static execution::PlanningBorrow<const AttributeReference> create(std::string name, duckdb::LogicalType type, bool nullable = true);
    static execution::PlanningBorrow<const AttributeReference> unapply(const execution::PlanningBorrow<const AttributeReference> &);
    static Metadata metadata(const std::string &name, const Metadata &source = {});
    static bool is_valid(const Metadata &metadata) { return metadata.contains(metadata_col_attr_key); }
    static bool is_preserved_on_delete(const Attribute &);
    static bool is_preserved_on_update(const Attribute &);
    static bool is_preserved_on_reinsert(const Attribute &);
};
class MetadataAttributeWithLogicalName {
public:
    static std::optional<std::pair<execution::PlanningBorrow<const AttributeReference>, std::string>>
        unapply(const execution::PlanningBorrow<const AttributeReference> &);
};
// namedExpressions.scala:573-738. These are file-source markers, not a
// replacement for the more general connector metadata column identity.
class FileSourceMetadataAttribute {
public:
    inline static constexpr const char *file_source_metadata_col_attr_key = "__file_source_metadata_col";
    static execution::PlanningBorrow<const AttributeReference> create(std::string, duckdb::LogicalType,
        bool nullable = false, TypeAnnotationsPtr = {});
    static execution::PlanningBorrow<const AttributeReference> unapply(
        const execution::PlanningBorrow<const AttributeReference> &);
    static Metadata metadata(const std::string &);
    static bool is_valid(const Metadata &);
    static bool is_supported_type(const duckdb::LogicalType &);
    static duckdb::LogicalType validate_type(const duckdb::LogicalType &);
    static AttributePtr cleanup_file_source_metadata_information(AttributePtr);
    static StructField cleanup_file_source_metadata_information(StructField);
};
class FileSourceConstantMetadataStructField {
public:
    inline static constexpr const char *file_source_constant_metadata_col_attr_key = "__file_source_constant_metadata_col";
    static StructField create(std::string, duckdb::LogicalType, bool nullable = true);
    static std::optional<StructField> unapply(const StructField &);
    static Metadata metadata(const std::string &);
    static bool is_valid(const duckdb::LogicalType &, const Metadata &);
};
class FileSourceConstantMetadataAttribute {
public:
    static execution::PlanningBorrow<const AttributeReference> unapply(
        const execution::PlanningBorrow<const AttributeReference> &);
};
class FileSourceGeneratedMetadataStructField {
public:
    inline static constexpr const char *file_source_generated_metadata_col_attr_key = "__file_source_generated_metadata_col";
    static StructField create(std::string name, std::string internal_name, duckdb::LogicalType,
        bool nullable = true);
    static std::optional<std::pair<StructField, std::string>> unapply(const StructField &);
    static Metadata metadata(const std::string &, const std::string &internal_name);
    static bool is_valid(const duckdb::LogicalType &, const Metadata &);
    static std::optional<std::string> get_internal_name_if_valid(const duckdb::LogicalType &, const Metadata &);
};
class FileSourceGeneratedMetadataAttribute {
public:
    static std::optional<std::pair<execution::PlanningBorrow<const AttributeReference>, std::string>>
        unapply(const execution::PlanningBorrow<const AttributeReference> &);
};
// C++ spelling of the source's implicit extension wrapper. Returning the original
// Borrow on a no-op preserves the Attribute's identity and immutable snapshot.
class MetadataColumnHelper {
public:
    explicit MetadataColumnHelper(AttributePtr attribute) : attribute_(std::move(attribute)) {
        if (!attribute_) throw std::invalid_argument("null metadata column attribute");
    }
    bool is_metadata_col() const { return MetadataAttribute::is_valid(attribute_->metadata()); }
    bool qualified_access_only() const;
    AttributePtr mark_as_qualified_access_only() const;
    AttributePtr mark_as_allow_any_access() const;
private:
    const AttributePtr attribute_;
};
} // namespace lemo::catalyst
