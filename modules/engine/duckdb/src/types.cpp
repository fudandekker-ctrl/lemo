#include "lemo/duckdb/types.hpp"
#include <iterator>
#include <stdexcept>

namespace lemo {
namespace {
using Id = duckdb::LogicalTypeId;
using Type = duckdb::LogicalType;

// The two wire domains refer to the same native scalar. Neither domain is
// used as an intermediate type to encode or decode the other.
struct ScalarBinding {
    const ScalarTypeMapping *wire;
    Id native;
};
constexpr ScalarBinding bindings[] = {
    {scalar_mapping(StorageTypeId::BigInt), Id::BIGINT},
    {scalar_mapping(StorageTypeId::Decimal), Id::DECIMAL},
    {scalar_mapping(StorageTypeId::Boolean), Id::BOOLEAN},
    {scalar_mapping(StorageTypeId::Varchar), Id::VARCHAR},
    {scalar_mapping(StorageTypeId::Date), Id::DATE},
    {scalar_mapping(StorageTypeId::Integer), Id::INTEGER},
    {scalar_mapping(StorageTypeId::Double), Id::DOUBLE},
    {scalar_mapping(StorageTypeId::SmallInt), Id::SMALLINT},
    {scalar_mapping(StorageTypeId::Float), Id::FLOAT},
    {scalar_mapping(StorageTypeId::Uuid), Id::UUID},
    {scalar_mapping(StorageTypeId::Blob), Id::BLOB},
    {scalar_mapping(StorageTypeId::Timestamp), Id::TIMESTAMP},
    {scalar_mapping(StorageTypeId::Time), Id::TIME},
    {scalar_mapping(StorageTypeId::TimestampTz), Id::TIMESTAMP_TZ},
    {scalar_mapping(StorageTypeId::TinyInt), Id::TINYINT},
    {scalar_mapping(StorageTypeId::UTinyInt), Id::UTINYINT},
    {scalar_mapping(StorageTypeId::USmallInt), Id::USMALLINT},
    {scalar_mapping(StorageTypeId::UInteger), Id::UINTEGER},
    {scalar_mapping(StorageTypeId::UBigInt), Id::UBIGINT},
};
constexpr bool complete_bindings() {
    if (std::size(bindings) != std::size(scalar_type_mappings)) return false;
    for (const auto &entry : bindings) {
        if (!entry.wire) return false;
        for (const auto &other : bindings)
            if (&entry != &other && (entry.wire == other.wire || entry.native == other.native)) return false;
    }
    return true;
}
static_assert(complete_bindings(), "missing or ambiguous native scalar mapping");

Type scalar_type(const ScalarTypeMapping &wire, uint32_t precision, uint32_t scale) {
    for (const auto &entry : bindings) {
        if (entry.wire->storage != wire.storage) continue;
        return entry.native == Id::DECIMAL ? Type::DECIMAL(precision, scale) : Type(entry.native);
    }
    throw std::invalid_argument("unsupported encoded DuckDB type");
}

const ScalarTypeMapping *exact_scalar(const Type &type) {
    if (!type.IsComplete() || type.HasAlias() || type.HasExtensionInfo()) return nullptr;
    for (const auto &entry : bindings) {
        if (entry.native != type.id()) continue;
        // The identifier alone loses collation and parameterized type info.
        const auto plain = entry.native == Id::DECIMAL
            ? Type::DECIMAL(duckdb::DecimalType::GetWidth(type), duckdb::DecimalType::GetScale(type))
            : Type(entry.native);
        return plain.EqualsIncludingCollation(type) ? entry.wire : nullptr;
    }
    return nullptr;
}

template<class Descriptor, class IdMember>
Descriptor encode_scalar(const Type &type, IdMember ScalarTypeMapping::*member) {
    const auto *wire = exact_scalar(type);
    if (!wire) throw UnsupportedTypeEncoding(type);
    Descriptor result{wire->*member};
    if (type.id() == Id::DECIMAL) {
        result.precision = duckdb::DecimalType::GetWidth(type);
        result.scale = duckdb::DecimalType::GetScale(type);
    }
    return result;
}

// Validate the entire tree once at entry, before accessing children or
// narrowing decimal parameters for DuckDB.
Type decode_storage(const StorageType &encoded) {
    switch (encoded.kind) {
    case StorageTypeId::InternalList: return Type::LIST(decode_storage(encoded.children.front()));
    case StorageTypeId::InternalStruct: {
        duckdb::child_list_t<Type> children;
        for (size_t i = 0; i < encoded.children.size(); ++i)
            children.emplace_back(encoded.child_names[i], decode_storage(encoded.children[i]));
        return Type::STRUCT(std::move(children));
    }
    default: return scalar_type(*scalar_mapping(encoded.kind), encoded.precision, encoded.scale);
    }
}
StorageType encode_storage_type(const duckdb::LogicalType &type, unsigned depth, size_t &nodes) {
    if (depth > 32 || ++nodes > 10000) throw UnsupportedTypeEncoding(type);
    if (type.id() == duckdb::LogicalTypeId::LIST) {
        if (!type.IsComplete() || type.HasAlias() || type.HasExtensionInfo()) throw UnsupportedTypeEncoding(type);
        StorageType result{StorageTypeId::InternalList};
        result.children.push_back(encode_storage_type(duckdb::ListType::GetChildType(type), depth + 1, nodes));
        return result;
    }
    if (type.id() != duckdb::LogicalTypeId::STRUCT) return encode_scalar<StorageType>(type, &ScalarTypeMapping::storage);
    if (!type.IsComplete() || type.HasAlias() || type.HasExtensionInfo()) throw UnsupportedTypeEncoding(type);
    StorageType result{StorageTypeId::InternalStruct};
    for (const auto &child : duckdb::StructType::GetChildTypes(type)) {
        result.child_names.push_back(child.first.GetIdentifierName());
        result.children.push_back(encode_storage_type(child.second, depth + 1, nodes));
    }
    return result;
}
}
bool is_duckdb_storage_scalar(const Type &type) {
    return exact_scalar(type) != nullptr;
}
Type decode_duckdb_type(const LogicalType &encoded) {
    return scalar_type(checked_scalar_mapping(encoded), encoded.precision, encoded.scale);
}
LogicalType encode_duckdb_type(const Type &type) {
    return encode_scalar<LogicalType>(type, &ScalarTypeMapping::logical);
}
Type decode_duckdb_type(const StorageType &encoded) {
    validate_storage_type(encoded);
    return decode_storage(encoded);
}
StorageType encode_duckdb_storage_type(const Type &type) {
    size_t nodes = 0;
    auto result = encode_storage_type(type, 0, nodes);
    validate_storage_type(result);
    return result;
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
    schema.reserve(encoded.size());
    for (const auto &field : encoded)
        schema.push_back({field.id, field.name, decode_storage(field.type), field.nullable});
    return schema;
}
DuckDBSchema decode_duckdb_schema(const LogicalSchema &encoded) {
    validate_schema(encoded);
    DuckDBSchema schema;
    schema.reserve(encoded.size());
    for (const auto &field : encoded)
        schema.push_back({field.id, field.name, decode_duckdb_type(field.type), field.nullable});
    return schema;
}
LogicalSchema encode_duckdb_schema(const DuckDBSchema &schema) {
    LogicalSchema encoded;
    encoded.reserve(schema.size());
    for (const auto &field : schema)
        encoded.push_back({field.id, field.name, encode_duckdb_type(field.type), field.nullable});
    validate_schema(encoded);
    return encoded;
}
} // namespace lemo
