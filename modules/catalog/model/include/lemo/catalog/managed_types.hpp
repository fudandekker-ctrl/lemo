#pragma once
#include "lemo/common/schema.hpp"
#include <stdexcept>
#include <string_view>

namespace lemo {
// Logical types stay in the owned table Schema. These are lossless standard
// Iceberg/Parquet storage domains, never intermediate Shuffle encodings.
inline DataType managed_storage_type(DataType type) {
    switch (type.kind) {
    case TypeKind::TinyInt: case TypeKind::SmallInt:
    case TypeKind::UTinyInt: case TypeKind::USmallInt:
        return {TypeKind::Integer};
    case TypeKind::UInteger:
        return {TypeKind::BigInt};
    case TypeKind::UBigInt:
        return {TypeKind::Decimal, 20, 0};
    default:
        return type;
    }
}
inline Schema managed_storage_schema(Schema schema) {
    for (auto &field : schema) field.type = managed_storage_type(field.type);
    return schema;
}
inline std::string managed_type_annotation(const DataType &type) {
    return managed_storage_type(type) == type ? std::string{} :
        "lemo.logical-type.v1:" + type_sql(type);
}
inline DataType managed_logical_type(const DataType &storage, std::string_view annotation) {
    constexpr std::string_view prefix = "lemo.logical-type.";
    if (annotation.substr(0, prefix.size()) != prefix) return storage;
    if (annotation == "lemo.logical-type.v1:TIME") {
        if (storage.kind != TypeKind::BigInt)
            throw std::invalid_argument("managed TIME requires integer microsecond storage");
        return {TypeKind::Time};
    }
    for (const auto kind : {TypeKind::TinyInt, TypeKind::SmallInt, TypeKind::UTinyInt,
                           TypeKind::USmallInt, TypeKind::UInteger, TypeKind::UBigInt}) {
        const DataType logical{kind};
        if (annotation == managed_type_annotation(logical)) {
            if (managed_storage_type(logical) != storage)
                throw std::invalid_argument("managed logical type differs from storage Schema");
            return logical;
        }
    }
    throw std::invalid_argument("unknown managed logical type annotation");
}
} // namespace lemo
