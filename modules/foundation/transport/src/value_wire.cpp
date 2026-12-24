#include "lemo/common/wire_namespace.hpp"
#include "lemo/transport/value_wire.hpp"
#include <stdexcept>
namespace lemo::protobuf {
namespace {
wire::DataType encode_storage_type(const StorageType &value) {
    wire::DataType result;
    result.set_kind(static_cast<wire::TypeKindValue>(value.kind));
    result.set_precision(value.precision);
    result.set_scale(value.scale);
    for (const auto &name : value.child_names) result.add_child_names(name);
    for (const auto &child : value.children) *result.add_children() = encode_storage_type(child);
    return result;
}
StorageType decode_storage_type(const wire::DataType &value, unsigned depth, size_t &nodes) {
    if (depth > 32 || ++nodes > 10000 || value.children_size() > 10000)
        throw std::invalid_argument("storage type tree limit");
    StorageType decoded{};
    if (!wire::TypeKindValue_IsValid(value.kind())) throw std::invalid_argument("invalid TypeKind");
    decoded.kind = static_cast<StorageTypeId>(value.kind());
    // LIST has one unnamed element type; STRUCT pairs each child with a name.
    // Check before copying the incoming arrays, then retain type_sql validation.
    if (decoded.kind == StorageTypeId::InternalList) {
        if (value.children_size() != 1 || value.child_names_size() != 0)
            throw std::invalid_argument("invalid LIST wire shape");
    } else if (value.children_size() != value.child_names_size()) {
        throw std::invalid_argument("storage type tree limit");
    }
    decoded.precision = value.precision();
    decoded.scale = value.scale();
    for (const auto &name : value.child_names()) decoded.child_names.push_back(name);
    for (const auto &child : value.children()) decoded.children.push_back(decode_storage_type(child, depth + 1, nodes));
    return decoded;
}
}
wire::DataType to_wire(const StorageType &value) {
    (void)type_sql(value);
    return encode_storage_type(value);
}
StorageType storage_from_wire(const wire::DataType &value) {
    size_t nodes = 0;
    auto decoded = decode_storage_type(value, 0, nodes);
    (void)type_sql(decoded);
    return decoded;
}

wire::ColumnField to_wire(const StorageField &value) {
    wire::ColumnField result;
    result.set_id(value.id);
    result.set_name(value.name);
    *result.mutable_type() = to_wire(value.type);
    result.set_nullable(value.nullable);
    return result;
}
StorageField storage_from_wire(const wire::ColumnField &value) {
    StorageField decoded{};
    decoded.id = value.id();
    decoded.name = value.name();
    decoded.type = storage_from_wire(value.type());
    decoded.nullable = value.nullable();
    return decoded;
}

wire::DataType to_wire(const LogicalType &value) {
    validate_table_scalar(value);
    wire::DataType result;
    result.set_kind(static_cast<wire::TypeKindValue>(value.kind));
    result.set_precision(value.precision);
    result.set_scale(value.scale);
    return result;
}
LogicalType from_wire(const wire::DataType &value) {
    if (value.children_size() || value.child_names_size() || !wire::TypeKindValue_IsValid(value.kind()))
        throw std::invalid_argument("invalid logical type");
    LogicalType result{static_cast<LogicalTypeId>(value.kind()), value.precision(), value.scale()};
    validate_table_scalar(result);
    return result;
}
wire::ColumnField to_wire(const LogicalField &value) {
    wire::ColumnField result;
    result.set_id(value.id);
    result.set_name(value.name);
    *result.mutable_type() = to_wire(value.type);
    result.set_nullable(value.nullable);
    return result;
}
LogicalField from_wire(const wire::ColumnField &value) {
    return {value.id(), value.name(), from_wire(value.type()), value.nullable()};
}

wire::Endpoint to_wire(const Endpoint &value) {
    wire::Endpoint result;
    result.set_host(value.host);
    result.set_port(value.port);
    return result;
}
Endpoint from_wire(const wire::Endpoint &value) {
    Endpoint decoded{};
    decoded.host = value.host();
    decoded.port = value.port();
    if (value.port() > UINT16_MAX) throw std::invalid_argument("invalid endpoint port");
    if (value.port()) return Endpoint::parse(value.host()+":"+std::to_string(value.port()));
    return decoded;
}

}
