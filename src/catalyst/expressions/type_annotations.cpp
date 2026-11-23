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
#include "cspark/catalyst/expressions/struct_field.hpp"
#include <duckdb/common/identifier.hpp>
namespace cspark::catalyst {
namespace {
size_t combine(size_t a, size_t b) { return a ^ (b + 0x9e3779b9 + (a << 6) + (a >> 2)); }
const duckdb::LogicalType &element_type(const duckdb::LogicalType &type) {
    if (type.id() == duckdb::LogicalTypeId::LIST) return duckdb::ListType::GetChildType(type);
    if (type.id() == duckdb::LogicalTypeId::ARRAY) return duckdb::ArrayType::GetChildType(type);
    throw std::invalid_argument("collection annotations require native LIST/ARRAY");
}
}
bool same_type_annotations(const TypeAnnotationsPtr &a, const TypeAnnotationsPtr &b) { return a == b || (a && b && *a == *b); }
size_t type_annotations_hash(const TypeAnnotationsPtr &a) { return a ? combine(1, a->hash_code()) : 0; }
void validate_type_annotations(const duckdb::LogicalType &type, const TypeAnnotationsPtr &annotations) {
    if (!annotations) return;
    if (!type.EqualsIncludingCollation(annotations->data_type())) throw std::invalid_argument("annotations differ from native type");
    // Native identifier equality may be case insensitive. Planning field
    // identity retains the exact spelling, including inside collections.
    if (duckdb::StructType::IsStruct(type)) {
        for (size_t i = 0; i < annotations->fields().size(); ++i) {
            const auto name = duckdb::StructType::IsUnnamed(type) ? duckdb::TupleType::GetChildName(i) :
                duckdb::StructType::GetChildName(type, i).GetIdentifierName();
            if (!duckdb::StructType::IsUnnamed(type) && name != annotations->fields()[i].name) throw std::invalid_argument("annotations differ from native field name");
            validate_type_annotations(duckdb::StructType::GetChildType(type, i), annotations->fields()[i].type_annotations);
        }
    } else if (type.id() == duckdb::LogicalTypeId::LIST || type.id() == duckdb::LogicalTypeId::ARRAY) {
        validate_type_annotations(element_type(type), annotations->children()[0]);
    } else if (type.id() == duckdb::LogicalTypeId::MAP) {
        validate_type_annotations(duckdb::MapType::KeyType(type), annotations->children()[0]);
        validate_type_annotations(duckdb::MapType::ValueType(type), annotations->children()[1]);
    }
}
bool same_type_ignoring_nullability_and_metadata(const duckdb::LogicalType &left, const TypeAnnotationsPtr &a,
                                               const duckdb::LogicalType &right, const TypeAnnotationsPtr &b, const FieldNameEquality &names_equal) {
    validate_type_annotations(left, a); validate_type_annotations(right, b);
    if (!left.EqualsIncludingCollation(right)) return false;
    if (duckdb::StructType::IsStruct(left)) {
        for (size_t i = 0; i < duckdb::StructType::GetChildCount(left); ++i) {
            const auto native_name = [](const duckdb::LogicalType &type, size_t ordinal) {
                return duckdb::StructType::IsUnnamed(type) ? duckdb::TupleType::GetChildName(ordinal) :
                    duckdb::StructType::GetChildName(type, ordinal).GetIdentifierName();
            };
            const auto left_name = a ? a->fields()[i].name : native_name(left, i);
            const auto right_name = b ? b->fields()[i].name : native_name(right, i);
            if (!(names_equal ? names_equal(left_name, right_name) : left_name == right_name)) return false;
            if (!same_type_ignoring_nullability_and_metadata(duckdb::StructType::GetChildType(left, i), a ? a->fields()[i].type_annotations : TypeAnnotationsPtr{},
                duckdb::StructType::GetChildType(right, i), b ? b->fields()[i].type_annotations : TypeAnnotationsPtr{}, names_equal)) return false;
        }
    } else if (left.id() == duckdb::LogicalTypeId::LIST || left.id() == duckdb::LogicalTypeId::ARRAY) {
        return same_type_ignoring_nullability_and_metadata(element_type(left), a ? a->children()[0] : TypeAnnotationsPtr{}, element_type(right), b ? b->children()[0] : TypeAnnotationsPtr{}, names_equal);
    } else if (left.id() == duckdb::LogicalTypeId::MAP) {
        return same_type_ignoring_nullability_and_metadata(duckdb::MapType::KeyType(left), a ? a->children()[0] : TypeAnnotationsPtr{}, duckdb::MapType::KeyType(right), b ? b->children()[0] : TypeAnnotationsPtr{}, names_equal) &&
            same_type_ignoring_nullability_and_metadata(duckdb::MapType::ValueType(left), a ? a->children()[1] : TypeAnnotationsPtr{}, duckdb::MapType::ValueType(right), b ? b->children()[1] : TypeAnnotationsPtr{}, names_equal);
    }
    return true;
}
bool same_type_structure_by_name(const AnnotatedType &left, const AnnotatedType &right, const FieldNameEquality &resolver) {
    if (!resolver) throw std::invalid_argument("missing structural field name resolver");
    const auto &l = left.native_type, &r = right.native_type;
    const auto array = [](const auto &t) { return t.id() == duckdb::LogicalTypeId::LIST || t.id() == duckdb::LogicalTypeId::ARRAY; };
    const auto nested = [](const AnnotatedType &type, const duckdb::LogicalType &child, size_t index) {
        return AnnotatedType(child, type.annotations ? type.annotations->children().at(index) : TypeAnnotationsPtr{});
    };
    if (array(l) && array(r))
        return same_type_structure_by_name(nested(left, element_type(l), 0), nested(right, element_type(r), 0), resolver);
    if (l.id() == duckdb::LogicalTypeId::MAP && r.id() == duckdb::LogicalTypeId::MAP)
        return same_type_structure_by_name(nested(left, duckdb::MapType::KeyType(l), 0), nested(right, duckdb::MapType::KeyType(r), 0), resolver) &&
            same_type_structure_by_name(nested(left, duckdb::MapType::ValueType(l), 1), nested(right, duckdb::MapType::ValueType(r), 1), resolver);
    if (duckdb::StructType::IsStruct(l) && duckdb::StructType::IsStruct(r)) {
        if (duckdb::StructType::GetChildCount(l) != duckdb::StructType::GetChildCount(r)) return false;
        const auto name = [](const AnnotatedType &t, size_t i) {
            return t.annotations ? t.annotations->fields().at(i).name : duckdb::StructType::IsUnnamed(t.native_type) ?
                duckdb::TupleType::GetChildName(i) : duckdb::StructType::GetChildName(t.native_type, i).GetIdentifierName();
        };
        for (size_t i = 0; i < duckdb::StructType::GetChildCount(l); ++i) {
            if (!resolver(name(left, i), name(right, i)) || !same_type_structure_by_name(
                AnnotatedType(duckdb::StructType::GetChildType(l, i), left.annotations ? left.annotations->fields().at(i).type_annotations : TypeAnnotationsPtr{}),
                AnnotatedType(duckdb::StructType::GetChildType(r, i), right.annotations ? right.annotations->fields().at(i).type_annotations : TypeAnnotationsPtr{}), resolver)) return false;
        }
    }
    // Includes different primitive types and different type families, exactly
    // as upstream: later coercion/CheckAnalysis owns their compatibility.
    return true;
}
TypeAnnotationsPtr merge_common_type_annotations(const duckdb::LogicalType &target, const std::vector<AnnotatedType> &all_inputs) {
    using Id = duckdb::LogicalTypeId;
    std::vector<AnnotatedType> inputs;
    for (const auto &input : all_inputs) if (input.native_type.id() != Id::SQLNULL) inputs.push_back(input);
    if (inputs.empty()) return TypeAnnotations::native_empty(target);
    if (target.EqualsIncludingCollation(inputs[0].native_type) &&
        std::all_of(inputs.begin(), inputs.end(), [&](const auto &input) { return input == inputs[0]; })) return inputs[0].annotations;
    // Unknown facts in an otherwise identical native schema remain unknown.
    if (std::all_of(inputs.begin(), inputs.end(), [&](const auto &input) { return target.EqualsIncludingCollation(input.native_type); }) &&
        std::any_of(inputs.begin(), inputs.end(), [](const auto &input) { return !input.annotations; })) return {};
    if (duckdb::StructType::IsStruct(target)) {
        const bool tuple = duckdb::StructType::IsUnnamed(target);
        const auto count = duckdb::StructType::GetChildCount(target);
        // An unnamed engine type cannot prove the logical names by itself.
        if (tuple && (!duckdb::StructType::IsStruct(inputs[0].native_type) || !inputs[0].annotations ||
            duckdb::StructType::GetChildCount(inputs[0].native_type) != count)) return {};
        std::vector<StructField> fields;
        for (size_t i = 0; i < count; ++i) {
            const auto &child_target = duckdb::StructType::GetChildType(target, i);
            const auto name = tuple ? inputs[0].annotations->fields()[i].name : duckdb::StructType::GetChildName(target, i).GetIdentifierName();
            std::vector<AnnotatedType> children; bool nullable = false;
            for (const auto &input : inputs) {
                if (!duckdb::StructType::IsStruct(input.native_type)) { nullable = true; continue; }
                const auto width = duckdb::StructType::GetChildCount(input.native_type);
                std::optional<size_t> ordinal;
                if (tuple && duckdb::StructType::IsUnnamed(input.native_type) && width == count) ordinal = i;
                else if (!tuple && !duckdb::StructType::IsUnnamed(input.native_type)) {
                    if (width == count && duckdb::StructType::GetChildName(input.native_type, i) == duckdb::Identifier(name)) ordinal = i;
                    else for (size_t j = 0; j < width; ++j) if (duckdb::StructType::GetChildName(input.native_type, j) == duckdb::Identifier(name)) { ordinal = j; break; }
                }
                if (!ordinal) { nullable = true; continue; }
                const auto &type = duckdb::StructType::GetChildType(input.native_type, *ordinal);
                const auto facts = input.annotations ? input.annotations->fields()[*ordinal].type_annotations : TypeAnnotationsPtr{};
                children.emplace_back(type, facts);
                // No native nested forceNullable proof: conversion remains
                // conservative. Identity children may retain their proof.
                nullable = nullable || !input.annotations || input.annotations->fields()[*ordinal].nullable || !type.EqualsIncludingCollation(child_target);
            }
            auto child_facts = children.empty() ? TypeAnnotationsPtr{} : merge_common_type_annotations(child_target, children);
            // Source findTypeForComplex rebuilds StructField without metadata.
            fields.push_back({name, child_target, nullable, Metadata{}, std::move(child_facts)});
        }
        return TypeAnnotations::struct_type(target, std::move(fields));
    }
    if (target.id() == Id::LIST || target.id() == Id::ARRAY) {
        const auto &child_target = element_type(target); std::vector<AnnotatedType> children; bool nullable = false;
        for (const auto &input : inputs) {
            if (input.native_type.id() != Id::LIST && input.native_type.id() != Id::ARRAY) { nullable = true; continue; }
            const auto &type = element_type(input.native_type);
            children.emplace_back(type, input.annotations ? input.annotations->children()[0] : TypeAnnotationsPtr{});
            nullable = nullable || !input.annotations || *input.annotations->contains_null() || !type.EqualsIncludingCollation(child_target);
        }
        return TypeAnnotations::collection(target, nullable, children.empty() ? TypeAnnotationsPtr{} : merge_common_type_annotations(child_target, children));
    }
    if (target.id() == Id::MAP) {
        const auto &key_target = duckdb::MapType::KeyType(target), &value_target = duckdb::MapType::ValueType(target);
        std::vector<AnnotatedType> keys, values; bool nullable = false;
        for (const auto &input : inputs) {
            if (input.native_type.id() != Id::MAP) { nullable = true; continue; }
            const auto &key = duckdb::MapType::KeyType(input.native_type), &value = duckdb::MapType::ValueType(input.native_type);
            keys.emplace_back(key, input.annotations ? input.annotations->children()[0] : TypeAnnotationsPtr{});
            values.emplace_back(value, input.annotations ? input.annotations->children()[1] : TypeAnnotationsPtr{});
            nullable = nullable || !input.annotations || *input.annotations->contains_null() || !value.EqualsIncludingCollation(value_target);
        }
        return TypeAnnotations::map(target, nullable,
            keys.empty() ? TypeAnnotationsPtr{} : merge_common_type_annotations(key_target, keys),
            values.empty() ? TypeAnnotationsPtr{} : merge_common_type_annotations(value_target, values));
    }
    return {};
}
bool StructField::operator==(const StructField &other) const {
    return name == other.name && data_type.EqualsIncludingCollation(other.data_type) && nullable == other.nullable &&
        metadata == other.metadata && same_type_annotations(type_annotations, other.type_annotations);
}
size_t StructField::hash_code() const {
    auto hash = combine(std::hash<std::string>{}(name), static_cast<size_t>(data_type.Hash()));
    hash = combine(hash, nullable); hash = combine(hash, metadata.hash_code());
    return combine(hash, type_annotations_hash(type_annotations));
}
TypeAnnotationsPtr TypeAnnotations::struct_type(duckdb::LogicalType type, std::vector<StructField> fields) {
    if (!duckdb::StructType::IsStruct(type) || fields.size() != duckdb::StructType::GetChildCount(type))
        throw std::invalid_argument("struct annotations differ from native field count/type");
    for (size_t i = 0; i < fields.size(); ++i) {
        const auto name = duckdb::StructType::IsUnnamed(type) ? duckdb::TupleType::GetChildName(i) :
            duckdb::StructType::GetChildName(type, i).GetIdentifierName();
        if ((!duckdb::StructType::IsUnnamed(type) && fields[i].name != name) || !fields[i].data_type.EqualsIncludingCollation(duckdb::StructType::GetChildType(type, i)))
            throw std::invalid_argument("struct annotation field differs from native name/type");
        validate_type_annotations(fields[i].data_type, fields[i].type_annotations);
    }
    return TypeAnnotationsPtr(new TypeAnnotations(std::move(type), std::move(fields), {}, {}));
}
TypeAnnotationsPtr TypeAnnotations::collection(duckdb::LogicalType type, bool nullable, TypeAnnotationsPtr element) {
    validate_type_annotations(element_type(type), element);
    return TypeAnnotationsPtr(new TypeAnnotations(std::move(type), {}, {std::move(element)}, nullable));
}
TypeAnnotationsPtr TypeAnnotations::map(duckdb::LogicalType type, bool nullable, TypeAnnotationsPtr key, TypeAnnotationsPtr value) {
    if (type.id() != duckdb::LogicalTypeId::MAP) throw std::invalid_argument("map annotations require native MAP");
    validate_type_annotations(duckdb::MapType::KeyType(type), key); validate_type_annotations(duckdb::MapType::ValueType(type), value);
    return TypeAnnotationsPtr(new TypeAnnotations(std::move(type), {}, {std::move(key), std::move(value)}, nullable));
}
TypeAnnotationsPtr TypeAnnotations::native_empty(const duckdb::LogicalType &type) {
    if (duckdb::StructType::IsStruct(type)) {
        std::vector<StructField> fields;
        for (size_t i = 0; i < duckdb::StructType::GetChildCount(type); ++i) {
            const auto &child = duckdb::StructType::GetChildType(type, i);
            const auto name = duckdb::StructType::IsUnnamed(type) ? duckdb::TupleType::GetChildName(i) : duckdb::StructType::GetChildName(type, i).GetIdentifierName();
            fields.push_back({name, child, true, {}, native_empty(child)});
        }
        return struct_type(type, std::move(fields));
    }
    if (type.id() == duckdb::LogicalTypeId::LIST || type.id() == duckdb::LogicalTypeId::ARRAY)
        return collection(type, true, native_empty(element_type(type)));
    if (type.id() == duckdb::LogicalTypeId::MAP)
        return map(type, true, native_empty(duckdb::MapType::KeyType(type)), native_empty(duckdb::MapType::ValueType(type)));
    return {};
}
TypeAnnotationsPtr TypeAnnotations::as_nullable() const {
    const auto normalize = [](const TypeAnnotationsPtr &child) { return child ? child->as_nullable() : TypeAnnotationsPtr{}; };
    if (duckdb::StructType::IsStruct(type_)) {
        auto fields = fields_;
        for (auto &field : fields) { field.nullable = true; field.type_annotations = normalize(field.type_annotations); }
        return struct_type(type_, std::move(fields));
    }
    if (type_.id() == duckdb::LogicalTypeId::MAP)
        return map(type_, true, normalize(children_[0]), normalize(children_[1]));
    return collection(type_, true, normalize(children_[0]));
}
bool TypeAnnotations::operator==(const TypeAnnotations &other) const {
    if (!type_.EqualsIncludingCollation(other.type_) || fields_ != other.fields_ || contains_null_ != other.contains_null_ || children_.size() != other.children_.size()) return false;
    for (size_t i = 0; i < children_.size(); ++i) if (!same_type_annotations(children_[i], other.children_[i])) return false;
    return true;
}
size_t TypeAnnotations::hash_code() const {
    size_t hash = static_cast<size_t>(type_.Hash());
    for (const auto &field : fields_) hash = combine(hash, field.hash_code());
    for (const auto &child : children_) hash = combine(hash, type_annotations_hash(child));
    return combine(hash, contains_null_ ? (*contains_null_ ? 2 : 1) : 0);
}
} // namespace cspark::catalyst
