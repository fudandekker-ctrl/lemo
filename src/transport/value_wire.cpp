#include "value_wire.hpp"
#include <stdexcept>
namespace cspark::protobuf {
wire::DataType to_wire(const DataType &value) {
    wire::DataType result;
    result.set_kind(static_cast<wire::TypeKindValue>(value.kind));
    result.set_precision(value.precision);
    result.set_scale(value.scale);
    return result;
}
DataType from_wire(const wire::DataType &value) {
    DataType decoded{};
    if (!wire::TypeKindValue_IsValid(value.kind())) throw std::invalid_argument("invalid TypeKind");
    decoded.kind = static_cast<TypeKind>(value.kind());
    decoded.precision = value.precision();
    decoded.scale = value.scale();
    return decoded;
}

wire::ColumnField to_wire(const ColumnField &value) {
    wire::ColumnField result;
    result.set_id(value.id);
    result.set_name(value.name);
    *result.mutable_type() = to_wire(value.type);
    result.set_nullable(value.nullable);
    return result;
}
ColumnField from_wire(const wire::ColumnField &value) {
    ColumnField decoded{};
    decoded.id = value.id();
    decoded.name = value.name();
    decoded.type = from_wire(value.type());
    decoded.nullable = value.nullable();
    return decoded;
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
