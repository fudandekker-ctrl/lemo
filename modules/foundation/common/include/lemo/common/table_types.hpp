#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>
#include <stdexcept>

namespace lemo {
// Only the public scalar domain participates in table definitions. IDs are
// pinned to the existing wire numbers, never to a DuckDB or Iceberg enum.
// Last bounds numeric input only. Wire IDs 19 and 20 are reserved for Task storage.
enum class LogicalTypeId {
    BigInt = 0, Decimal = 1, Boolean = 2, Varchar = 3, Date = 4, Integer = 5,
    Double = 6, SmallInt = 7, Float = 8, Uuid = 9, Blob = 10, Timestamp = 11,
    Time = 12, TimestampTz = 13, TinyInt = 14, UTinyInt = 15, USmallInt = 16,
    UInteger = 17, UBigInt = 18, Last = UBigInt
};

// A table carrier can have the same scalar representation as its logical
// field. The format adapter decides which pairs are valid for a given table.
enum class StorageTypeId {
    BigInt = 0, Decimal = 1, Boolean = 2, Varchar = 3, Date = 4, Integer = 5,
    Double = 6, SmallInt = 7, Float = 8, Uuid = 9, Blob = 10, Timestamp = 11,
    Time = 12, TimestampTz = 13, TinyInt = 14, UTinyInt = 15, USmallInt = 16,
    UInteger = 17, UBigInt = 18, Last = UBigInt,
    InternalStruct = 19, InternalList = 20
};

// Text Task descriptors can carry both table scalars and internal nodes.
// A numeric bound limits parsing, it does not grant scalar membership.
inline constexpr unsigned max_storage_type_id = [] {
    auto maximum = static_cast<unsigned>(StorageTypeId::Last);
    for (auto kind : {StorageTypeId::InternalStruct, StorageTypeId::InternalList})
        if (static_cast<unsigned>(kind) > maximum) maximum = static_cast<unsigned>(kind);
    return maximum;
}();

struct LogicalType {
    LogicalTypeId kind = LogicalTypeId::BigInt;
    uint32_t precision = 0;
    uint32_t scale = 0;

    friend bool operator==(LogicalType a, LogicalType b) {
        return a.kind == b.kind && a.precision == b.precision && a.scale == b.scale;
    }
    friend bool operator!=(LogicalType a, LogicalType b) { return !(a == b); }
};

// Only Task storage may have nested children. A table carrier must be scalar.
struct StorageType {
    StorageTypeId kind = StorageTypeId::BigInt;
    uint32_t precision = 0;
    uint32_t scale = 0;
    std::vector<std::string> child_names = {};
    std::vector<StorageType> children = {};
};
bool operator==(const StorageType &a, const StorageType &b);
bool operator!=(const StorageType &a, const StorageType &b);

template <typename Type>
struct TypedField {
    uint32_t id;
    std::string name;
    Type type;
    bool nullable = true;

    friend bool operator==(const TypedField &a, const TypedField &b) {
        return a.id == b.id && a.name == b.name && a.type == b.type && a.nullable == b.nullable;
    }
    friend bool operator!=(const TypedField &a, const TypedField &b) { return !(a == b); }
};

using LogicalField = TypedField<LogicalType>;
using StorageField = TypedField<StorageType>;
using LogicalSchema = std::vector<LogicalField>;
using StorageSchema = std::vector<StorageField>;

// Exact scalar representations only. Widening and versioned annotations belong
// to the table format. Neither column is an index into the other domain.
struct ScalarTypeMapping {
    LogicalTypeId logical;
    StorageTypeId storage;
};

inline constexpr ScalarTypeMapping scalar_type_mappings[] = {
    {LogicalTypeId::BigInt, StorageTypeId::BigInt},
    {LogicalTypeId::Decimal, StorageTypeId::Decimal},
    {LogicalTypeId::Boolean, StorageTypeId::Boolean},
    {LogicalTypeId::Varchar, StorageTypeId::Varchar},
    {LogicalTypeId::Date, StorageTypeId::Date},
    {LogicalTypeId::Integer, StorageTypeId::Integer},
    {LogicalTypeId::Double, StorageTypeId::Double},
    {LogicalTypeId::SmallInt, StorageTypeId::SmallInt},
    {LogicalTypeId::Float, StorageTypeId::Float},
    {LogicalTypeId::Uuid, StorageTypeId::Uuid},
    {LogicalTypeId::Blob, StorageTypeId::Blob},
    {LogicalTypeId::Timestamp, StorageTypeId::Timestamp},
    {LogicalTypeId::Time, StorageTypeId::Time},
    {LogicalTypeId::TimestampTz, StorageTypeId::TimestampTz},
    {LogicalTypeId::TinyInt, StorageTypeId::TinyInt},
    {LogicalTypeId::UTinyInt, StorageTypeId::UTinyInt},
    {LogicalTypeId::USmallInt, StorageTypeId::USmallInt},
    {LogicalTypeId::UInteger, StorageTypeId::UInteger},
    {LogicalTypeId::UBigInt, StorageTypeId::UBigInt},
};

namespace table_type_detail {
template <typename Id, std::size_t N>
constexpr const ScalarTypeMapping *find_mapping(const ScalarTypeMapping (&mappings)[N],
                                               Id ScalarTypeMapping::*key, Id kind) {
    for (const auto &entry : mappings)
        if (entry.*key == kind) return &entry;
    return nullptr;
}

template <std::size_t N>
constexpr bool valid_mappings(const ScalarTypeMapping (&mappings)[N]) {
    for (const auto &entry : mappings) {
        const auto id = static_cast<unsigned>(entry.logical);
        if (id > static_cast<unsigned>(LogicalTypeId::Last) ||
            id == static_cast<unsigned>(StorageTypeId::InternalStruct) ||
            id == static_cast<unsigned>(StorageTypeId::InternalList) ||
            static_cast<unsigned>(entry.storage) > static_cast<unsigned>(StorageTypeId::Last) ||
            entry.storage == StorageTypeId::InternalStruct || entry.storage == StorageTypeId::InternalList)
            return false;
        // A duplicate would resolve to an earlier entry in at least one direction.
        if (find_mapping(mappings, &ScalarTypeMapping::logical, entry.logical) != &entry ||
            find_mapping(mappings, &ScalarTypeMapping::storage, entry.storage) != &entry)
            return false;
    }
    return true;
}
static_assert(valid_mappings(scalar_type_mappings), "ambiguous or reserved scalar type mapping");
} // namespace table_type_detail

constexpr const ScalarTypeMapping *scalar_mapping(LogicalTypeId kind) {
    return table_type_detail::find_mapping(scalar_type_mappings, &ScalarTypeMapping::logical, kind);
}
constexpr const ScalarTypeMapping *scalar_mapping(StorageTypeId kind) {
    return table_type_detail::find_mapping(scalar_type_mappings, &ScalarTypeMapping::storage, kind);
}

// The same scalar parameter rules apply to both table domains and the
// existing scalar wire format. Nested Task types have their own validation.
template <typename Id>
void validate_scalar_parameters(Id kind, uint32_t precision, uint32_t scale) {
    if (kind == Id::Decimal) {
        if (precision == 0 || precision > 38 || scale > precision)
            throw std::invalid_argument("invalid DECIMAL precision/scale");
    } else if (precision || scale) {
        throw std::invalid_argument("precision/scale on non-DECIMAL type");
    }
}

inline const ScalarTypeMapping &checked_scalar_mapping(LogicalType type) {
    const auto *mapping = scalar_mapping(type.kind);
    if (!mapping) throw std::invalid_argument("invalid logical scalar type");
    validate_scalar_parameters(type.kind, type.precision, type.scale);
    return *mapping;
}
inline const ScalarTypeMapping &checked_scalar_mapping(const StorageType &type) {
    const auto *mapping = scalar_mapping(type.kind);
    if (!mapping || !type.child_names.empty() || !type.children.empty())
        throw std::invalid_argument("invalid table storage scalar");
    validate_scalar_parameters(type.kind, type.precision, type.scale);
    return *mapping;
}

inline void validate_table_scalar(LogicalType type) { (void)checked_scalar_mapping(type); }
inline void validate_table_scalar(const StorageType &type) { (void)checked_scalar_mapping(type); }

inline StorageType scalar_storage_type(LogicalType type) {
    return {checked_scalar_mapping(type).storage, type.precision, type.scale};
}
inline LogicalType logical_scalar_type(const StorageType &type) {
    return {checked_scalar_mapping(type).logical, type.precision, type.scale};
}

template <typename Field, typename Source, typename Map>
std::vector<Field> map_table_fields(const std::vector<Source> &fields, Map map) {
    std::vector<Field> result;
    result.reserve(fields.size());
    for (const auto &field : fields)
        result.push_back({field.id, field.name, map(field.type), field.nullable});
    return result;
}
inline LogicalSchema logical_scalar_schema(const StorageSchema &schema) {
    return map_table_fields<LogicalField>(schema, logical_scalar_type);
}
inline StorageSchema scalar_storage_schema(const LogicalSchema &schema) {
    return map_table_fields<StorageField>(schema, scalar_storage_type);
}
} // namespace lemo
