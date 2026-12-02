// Spark 4.0.1 DataType.scala:489–513/546–594; Apache-2.0.
#pragma once
#include "lemo/catalyst/expressions/struct_field.hpp"
namespace lemo::catalyst::set_operation_description {
// Schema comparison only: leaves stay native engine types. No casts or value
// computation occur here. The physical consumer independently checks binding.
inline bool same_type(const duckdb::LogicalType &left, const TypeAnnotationsPtr &a,
        const duckdb::LogicalType &right, const TypeAnnotationsPtr &b, const FieldNameEquality &names) {
    validate_type_annotations(left, a); validate_type_annotations(right, b);
    if (left.HasAlias() != right.HasAlias() || (left.HasAlias() && left.GetAlias() != right.GetAlias())) return false;
    const bool lstruct = duckdb::StructType::IsStruct(left), rstruct = duckdb::StructType::IsStruct(right);
    if (lstruct || rstruct) {
        if (!lstruct || !rstruct || duckdb::StructType::GetChildCount(left) != duckdb::StructType::GetChildCount(right)) return false;
        const auto name = [](const auto &type, const auto &annotations, size_t i) {
            return annotations ? annotations->fields().at(i).name : duckdb::StructType::IsUnnamed(type) ? duckdb::TupleType::GetChildName(i) : duckdb::StructType::GetChildName(type, i).GetIdentifierName();
        };
        for (size_t i = 0; i < duckdb::StructType::GetChildCount(left); ++i) {
            if (!names(name(left, a, i), name(right, b, i)) || !same_type(duckdb::StructType::GetChildType(left, i), a ? a->fields().at(i).type_annotations : TypeAnnotationsPtr{},
                    duckdb::StructType::GetChildType(right, i), b ? b->fields().at(i).type_annotations : TypeAnnotationsPtr{}, names)) return false;
        }
        return true;
    }
    if (left.id() != right.id()) return false;
    const auto nested = [](const TypeAnnotationsPtr &facts, size_t i) { return facts ? facts->children().at(i) : TypeAnnotationsPtr{}; };
    if (left.id() == duckdb::LogicalTypeId::LIST || left.id() == duckdb::LogicalTypeId::ARRAY) {
        if (left.id() == duckdb::LogicalTypeId::ARRAY && duckdb::ArrayType::GetSize(left) != duckdb::ArrayType::GetSize(right)) return false;
        const auto child = [](const auto &type) { return type.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type) : duckdb::ArrayType::GetChildType(type); };
        return same_type(child(left), nested(a, 0), child(right), nested(b, 0), names);
    }
    if (left.id() == duckdb::LogicalTypeId::MAP)
        return same_type(duckdb::MapType::KeyType(left), nested(a, 0), duckdb::MapType::KeyType(right), nested(b, 0), names) &&
            same_type(duckdb::MapType::ValueType(left), nested(a, 1), duckdb::MapType::ValueType(right), nested(b, 1), names);
    return left.EqualsIncludingCollation(right);
}
} // namespace lemo::catalyst::set_operation_description
