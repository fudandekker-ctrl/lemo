#pragma once

#include "lemo/common/schema.hpp"
#include <string_view>

namespace lemo {
// Only non-identity mappings need a marker. TIME on BIGINT is an explicit
// per-version override, never inferred from the default mapping.
struct ManagedTypeMapping {
    LogicalTypeId logical;
    StorageType storage;
    std::string_view annotation;
};
inline const ManagedTypeMapping managed_integer_types[] = {
    {LogicalTypeId::TinyInt, {StorageTypeId::Integer}, "lemo.logical-type.v1:TINYINT"},
    {LogicalTypeId::SmallInt, {StorageTypeId::Integer}, "lemo.logical-type.v1:SMALLINT"},
    {LogicalTypeId::UTinyInt, {StorageTypeId::Integer}, "lemo.logical-type.v1:UTINYINT"},
    {LogicalTypeId::USmallInt, {StorageTypeId::Integer}, "lemo.logical-type.v1:USMALLINT"},
    {LogicalTypeId::UInteger, {StorageTypeId::BigInt}, "lemo.logical-type.v1:UINTEGER"},
    {LogicalTypeId::UBigInt, {StorageTypeId::Decimal, 20, 0}, "lemo.logical-type.v1:UBIGINT"}
};
inline StorageType managed_storage_type(LogicalType type) {
    validate_table_scalar(type);
    for (const auto &entry : managed_integer_types)
        if (entry.logical == type.kind) return entry.storage;
    return scalar_storage_type(type);
}
inline StorageSchema managed_storage_schema(const LogicalSchema &schema) {
    return map_table_fields<StorageField>(schema, managed_storage_type);
}
inline bool matches_managed_field(const LogicalField &logical, const StorageField &stored) {
    if (logical.id != stored.id || logical.name != stored.name || logical.nullable != stored.nullable)
        return false;
    return stored.type == managed_storage_type(logical.type) ||
        (logical.type.kind == LogicalTypeId::Time && stored.type == StorageType{StorageTypeId::BigInt});
}

// An omitted layout is the historical encoding. An explicit one is complete
// and follows the logical column order, including non-contiguous field IDs.
inline void validate_catalog_storage(const LogicalSchema &logical, const StorageSchema &stored) {
    if (stored.empty()) return;
    if (stored.size() != logical.size())
        throw std::invalid_argument("catalog storage schema width mismatch");
    validate_schema(logical);
    for (size_t i = 0; i < logical.size(); ++i)
        if (!matches_managed_field(logical[i], stored[i]))
            throw std::invalid_argument("catalog storage field mismatch");
}
inline std::string managed_type_annotation(LogicalType type) {
    validate_table_scalar(type);
    for (const auto &entry : managed_integer_types)
        if (entry.logical == type.kind) return std::string(entry.annotation);
    return {};
}
inline LogicalType managed_logical_type(const StorageType &storage, std::string_view annotation) {
    validate_table_scalar(storage);
    constexpr std::string_view prefix = "lemo.logical-type.";
    if (annotation.substr(0, prefix.size()) != prefix)
        return logical_scalar_type(storage);
    if (annotation == "lemo.logical-type.v1:TIME") {
        if (storage.kind != StorageTypeId::BigInt)
            throw std::invalid_argument("managed TIME requires integer microsecond storage");
        return {LogicalTypeId::Time};
    }
    for (const auto &entry : managed_integer_types) {
        if (annotation == entry.annotation) {
            if (entry.storage != storage)
                throw std::invalid_argument("managed logical type differs from storage Schema");
            return {entry.logical};
        }
    }
    throw std::invalid_argument("unknown managed logical type annotation");
}
} // namespace lemo
