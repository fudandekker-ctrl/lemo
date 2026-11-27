#include "lemo/duckdb/types.hpp"
#include <stdexcept>

namespace lemo {
duckdb::LogicalType decode_duckdb_type(const DataType &encoded) {
    // Check parameters before narrowing them to DuckDB's decimal width/scale.
    type_sql(encoded);
    using T = duckdb::LogicalType;
    switch (encoded.kind) {
    case TypeKind::InternalList: return T::LIST(decode_duckdb_type(encoded.children.at(0)));
    case TypeKind::InternalStruct: {
        duckdb::child_list_t<T> children;
        for (size_t i = 0; i < encoded.children.size(); ++i)
            children.emplace_back(encoded.child_names[i], decode_duckdb_type(encoded.children[i]));
        return T::STRUCT(std::move(children));
    }
    case TypeKind::BigInt: return T::BIGINT;
    case TypeKind::Decimal: return T::DECIMAL(encoded.precision, encoded.scale);
    case TypeKind::Boolean: return T::BOOLEAN;
    case TypeKind::Varchar: return T::VARCHAR;
    case TypeKind::Date: return T::DATE;
    case TypeKind::Integer: return T::INTEGER;
    case TypeKind::Double: return T::DOUBLE;
    case TypeKind::SmallInt: return T::SMALLINT;
    case TypeKind::Float: return T::FLOAT;
    case TypeKind::Uuid: return T::UUID;
    case TypeKind::Blob: return T::BLOB;
    case TypeKind::Timestamp: return T::TIMESTAMP;
    case TypeKind::Time: return T::TIME;
    case TypeKind::TimestampTz: return T::TIMESTAMP_TZ;
    case TypeKind::TinyInt: return T::TINYINT;
    case TypeKind::UTinyInt: return T::UTINYINT;
    case TypeKind::USmallInt: return T::USMALLINT;
    case TypeKind::UInteger: return T::UINTEGER;
    case TypeKind::UBigInt: return T::UBIGINT;
    }
    throw std::invalid_argument("unsupported encoded DuckDB type");
}
DataType encode_duckdb_type(const duckdb::LogicalType &type) {
    if (type.IsComplete()) {
        if (type.id() == duckdb::LogicalTypeId::DECIMAL) {
            DataType encoded{TypeKind::Decimal, duckdb::DecimalType::GetWidth(type), duckdb::DecimalType::GetScale(type)};
            if (decode_duckdb_type(encoded).EqualsIncludingCollation(type)) return encoded;
        } else {
            for (unsigned kind = 0; kind <= unsigned(TypeKind::Last); ++kind) {
                if (kind == unsigned(TypeKind::Decimal)) continue;
                DataType encoded{static_cast<TypeKind>(kind)};
                if (decode_duckdb_type(encoded).EqualsIncludingCollation(type)) return encoded;
            }
        }
    }
    throw UnsupportedTypeEncoding(type);
}
namespace {
DataType encode_storage_type(const duckdb::LogicalType &type, unsigned depth, size_t &nodes) {
    if (depth > 32 || ++nodes > 10000) throw UnsupportedTypeEncoding(type);
    if (type.id() == duckdb::LogicalTypeId::LIST) {
        if (!type.IsComplete() || type.HasAlias() || type.HasExtensionInfo()) throw UnsupportedTypeEncoding(type);
        DataType result{TypeKind::InternalList};
        result.children.push_back(encode_storage_type(duckdb::ListType::GetChildType(type), depth + 1, nodes));
        return result;
    }
    if (type.id() != duckdb::LogicalTypeId::STRUCT) return encode_duckdb_type(type);
    if (!type.IsComplete() || type.HasAlias() || type.HasExtensionInfo()) throw UnsupportedTypeEncoding(type);
    DataType result{TypeKind::InternalStruct};
    for (const auto &child : duckdb::StructType::GetChildTypes(type)) {
        result.child_names.push_back(child.first.GetIdentifierName());
        result.children.push_back(encode_storage_type(child.second, depth + 1, nodes));
    }
    (void)type_sql(result);
    return result;
}
}
DataType encode_duckdb_storage_type(const duckdb::LogicalType &type) {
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
DuckDBSchema decode_duckdb_schema(const Schema &encoded) {
    validate_storage_schema(encoded);
    DuckDBSchema schema;
    for (const auto &field : encoded)
        schema.push_back({field.id, field.name, decode_duckdb_type(field.type), field.nullable});
    return schema;
}
Schema encode_duckdb_schema(const DuckDBSchema &schema) {
    Schema encoded;
    for (const auto &field : schema)
        encoded.push_back({field.id, field.name, encode_duckdb_type(field.type), field.nullable});
    validate_schema(encoded);
    return encoded;
}
} // namespace lemo
