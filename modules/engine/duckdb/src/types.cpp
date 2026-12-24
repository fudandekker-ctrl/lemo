#include "lemo/duckdb/types.hpp"
#include <stdexcept>

namespace lemo {
duckdb::LogicalType decode_duckdb_type(const LogicalType &encoded) {
    // Check parameters before narrowing them to DuckDB's decimal width/scale.
    type_sql(encoded);
    using T = duckdb::LogicalType;
    switch (encoded.kind) {
    case LogicalTypeId::BigInt: return T::BIGINT;
    case LogicalTypeId::Decimal: return T::DECIMAL(encoded.precision, encoded.scale);
    case LogicalTypeId::Boolean: return T::BOOLEAN;
    case LogicalTypeId::Varchar: return T::VARCHAR;
    case LogicalTypeId::Date: return T::DATE;
    case LogicalTypeId::Integer: return T::INTEGER;
    case LogicalTypeId::Double: return T::DOUBLE;
    case LogicalTypeId::SmallInt: return T::SMALLINT;
    case LogicalTypeId::Float: return T::FLOAT;
    case LogicalTypeId::Uuid: return T::UUID;
    case LogicalTypeId::Blob: return T::BLOB;
    case LogicalTypeId::Timestamp: return T::TIMESTAMP;
    case LogicalTypeId::Time: return T::TIME;
    case LogicalTypeId::TimestampTz: return T::TIMESTAMP_TZ;
    case LogicalTypeId::TinyInt: return T::TINYINT;
    case LogicalTypeId::UTinyInt: return T::UTINYINT;
    case LogicalTypeId::USmallInt: return T::USMALLINT;
    case LogicalTypeId::UInteger: return T::UINTEGER;
    case LogicalTypeId::UBigInt: return T::UBIGINT;
    }
    throw std::invalid_argument("unsupported encoded DuckDB type");
}
LogicalType encode_duckdb_type(const duckdb::LogicalType &type) {
    if (type.IsComplete()) {
        if (type.id() == duckdb::LogicalTypeId::DECIMAL) {
            LogicalType encoded{LogicalTypeId::Decimal, duckdb::DecimalType::GetWidth(type), duckdb::DecimalType::GetScale(type)};
            if (decode_duckdb_type(encoded).EqualsIncludingCollation(type)) return encoded;
        } else {
            for (unsigned kind = 0; kind <= unsigned(LogicalTypeId::Last); ++kind) {
                if (kind == unsigned(LogicalTypeId::Decimal)) continue;
                LogicalType encoded{static_cast<LogicalTypeId>(kind)};
                if (decode_duckdb_type(encoded).EqualsIncludingCollation(type)) return encoded;
            }
        }
    }
    throw UnsupportedTypeEncoding(type);
}
ComputeType decode_duckdb_type(const StorageType &encoded) {
    (void)type_sql(encoded);
    using T = duckdb::LogicalType;
    switch (encoded.kind) {
    case StorageTypeId::InternalList: return T::LIST(decode_duckdb_type(encoded.children.at(0)));
    case StorageTypeId::InternalStruct: {
        duckdb::child_list_t<T> children;
        for (size_t i = 0; i < encoded.children.size(); ++i)
            children.emplace_back(encoded.child_names[i], decode_duckdb_type(encoded.children[i]));
        return T::STRUCT(std::move(children));
    }
    default: return decode_duckdb_type(logical_scalar_type(encoded));
    }
}
namespace {
StorageType encode_storage_type(const duckdb::LogicalType &type, unsigned depth, size_t &nodes) {
    if (depth > 32 || ++nodes > 10000) throw UnsupportedTypeEncoding(type);
    if (type.id() == duckdb::LogicalTypeId::LIST) {
        if (!type.IsComplete() || type.HasAlias() || type.HasExtensionInfo()) throw UnsupportedTypeEncoding(type);
        StorageType result{StorageTypeId::InternalList};
        result.children.push_back(encode_storage_type(duckdb::ListType::GetChildType(type), depth + 1, nodes));
        return result;
    }
    if (type.id() != duckdb::LogicalTypeId::STRUCT) return scalar_storage_type(encode_duckdb_type(type));
    if (!type.IsComplete() || type.HasAlias() || type.HasExtensionInfo()) throw UnsupportedTypeEncoding(type);
    StorageType result{StorageTypeId::InternalStruct};
    for (const auto &child : duckdb::StructType::GetChildTypes(type)) {
        result.child_names.push_back(child.first.GetIdentifierName());
        result.children.push_back(encode_storage_type(child.second, depth + 1, nodes));
    }
    (void)type_sql(result);
    return result;
}
}
StorageType encode_duckdb_storage_type(const duckdb::LogicalType &type) {
    size_t nodes = 0;
    return encode_storage_type(type, 0, nodes);
}
bool same_duckdb_types(const std::vector<duckdb::LogicalType> &left,
    const std::vector<duckdb::LogicalType> &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i)
        if (!left[i].EqualsIncludingCollation(right[i])) return false;
    return true;
}
DuckDBSchema decode_duckdb_schema(const StorageSchema &encoded) {
    validate_storage_schema(encoded);
    DuckDBSchema schema;
    for (const auto &field : encoded)
        schema.push_back({field.id, field.name, decode_duckdb_type(field.type), field.nullable});
    return schema;
}
DuckDBSchema decode_duckdb_schema(const LogicalSchema &encoded) {
    validate_schema(encoded);
    DuckDBSchema schema;
    for (const auto &field : encoded)
        schema.push_back({field.id, field.name, decode_duckdb_type(field.type), field.nullable});
    return schema;
}
LogicalSchema encode_duckdb_schema(const DuckDBSchema &schema) {
    LogicalSchema encoded;
    for (const auto &field : schema)
        encoded.push_back({field.id, field.name, encode_duckdb_type(field.type), field.nullable});
    validate_schema(encoded);
    return encoded;
}
} // namespace lemo
