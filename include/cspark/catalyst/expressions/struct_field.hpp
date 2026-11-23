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
#include "cspark/catalyst/expressions/metadata.hpp"
#include <duckdb/common/types.hpp>
#include <optional>
#include <functional>

namespace cspark::catalyst {
class TypeAnnotations;
using TypeAnnotationsPtr = std::shared_ptr<const TypeAnnotations>;
bool same_type_annotations(const TypeAnnotationsPtr &, const TypeAnnotationsPtr &);
size_t type_annotations_hash(const TypeAnnotationsPtr &);
void validate_type_annotations(const duckdb::LogicalType &, const TypeAnnotationsPtr &);
using FieldNameEquality = std::function<bool(const std::string &, const std::string &)>;
bool same_type_ignoring_nullability_and_metadata(const duckdb::LogicalType &, const TypeAnnotationsPtr &,
                                               const duckdb::LogicalType &, const TypeAnnotationsPtr &, const FieldNameEquality & = {});
// Planning attachment to a native computational type, not another type system.
struct AnnotatedType {
    const duckdb::LogicalType native_type;
    const TypeAnnotationsPtr annotations;
    AnnotatedType(duckdb::LogicalType type, TypeAnnotationsPtr facts = {})
        : native_type(std::move(type)), annotations(std::move(facts)) { validate_type_annotations(native_type, annotations); }
    bool operator==(const AnnotatedType &other) const {
        return native_type.EqualsIncludingCollation(other.native_type) && same_type_annotations(annotations, other.annotations);
    }
};
// Spark DataType.equalsStructurallyByName: compare only complex shape/names;
// leaf computational types and NULL/metadata are deliberately ignored.
bool same_type_structure_by_name(const AnnotatedType &, const AnnotatedType &, const FieldNameEquality &);
TypeAnnotationsPtr merge_common_type_annotations(const duckdb::LogicalType &native_target, const std::vector<AnnotatedType> &inputs);
// Spark StructField annotations around one native computational type.
struct StructField {
    std::string name;
    duckdb::LogicalType data_type;
    bool nullable = true;
    Metadata metadata;
    TypeAnnotationsPtr type_annotations;
    bool operator==(const StructField &) const;
    size_t hash_code() const;
};
// Metadata only. Native type/field positions are validated by the factories.
// Named STRUCT fields must match exactly; TUPLE has no native field names,
// so its logical names are carried by the positional annotations.
// A null pointer means unknown; an explicit native_empty tree means that the
// native schema supplies no metadata and no nested NOT NULL proof.
class TypeAnnotations final {
public:
    static TypeAnnotationsPtr struct_type(duckdb::LogicalType, std::vector<StructField>);
    static TypeAnnotationsPtr collection(duckdb::LogicalType, bool contains_null, TypeAnnotationsPtr element = {});
    static TypeAnnotationsPtr map(duckdb::LogicalType, bool value_contains_null, TypeAnnotationsPtr key = {}, TypeAnnotationsPtr value = {});
    static TypeAnnotationsPtr native_empty(const duckdb::LogicalType &);
    const duckdb::LogicalType &data_type() const { return type_; }
    const std::vector<StructField> &fields() const { return fields_; }
    const std::vector<TypeAnnotationsPtr> &children() const { return children_; }
    const std::optional<bool> &contains_null() const { return contains_null_; }
    TypeAnnotationsPtr as_nullable() const;
    bool operator==(const TypeAnnotations &) const;
    size_t hash_code() const;
private:
    TypeAnnotations(duckdb::LogicalType type, std::vector<StructField> fields,
                    std::vector<TypeAnnotationsPtr> children, std::optional<bool> contains_null)
        : type_(std::move(type)), fields_(std::move(fields)), children_(std::move(children)), contains_null_(contains_null) {}
    const duckdb::LogicalType type_;
    const std::vector<StructField> fields_;
    const std::vector<TypeAnnotationsPtr> children_;
    const std::optional<bool> contains_null_;
};
} // namespace cspark::catalyst
