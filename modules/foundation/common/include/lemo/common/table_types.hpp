#pragma once

#include <cstdint>
#include <string>
#include <vector>
#include <stdexcept>

namespace lemo {
// Only the public scalar domain participates in table definitions. IDs are
// pinned to the existing wire numbers, never to a DuckDB or Iceberg enum.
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

inline void validate_table_scalar(LogicalType type) {
    if (static_cast<unsigned>(type.kind) > static_cast<unsigned>(LogicalTypeId::Last))
        throw std::invalid_argument("invalid logical scalar type");
    validate_scalar_parameters(type.kind, type.precision, type.scale);
}
inline void validate_table_scalar(const StorageType &type) {
    if (static_cast<unsigned>(type.kind) > static_cast<unsigned>(StorageTypeId::Last) ||
        !type.child_names.empty() || !type.children.empty())
        throw std::invalid_argument("invalid table storage scalar");
    validate_scalar_parameters(type.kind, type.precision, type.scale);
}

// Same scalar and parameters, with no widening or managed-table annotation.
// Use only on boundaries whose contract requires the identity representation.
inline StorageType scalar_storage_type(LogicalType type) {
    validate_table_scalar(type);
    return {static_cast<StorageTypeId>(type.kind), type.precision, type.scale};
}
inline LogicalType logical_scalar_type(const StorageType &type) {
    validate_table_scalar(type);
    return {static_cast<LogicalTypeId>(type.kind), type.precision, type.scale};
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
