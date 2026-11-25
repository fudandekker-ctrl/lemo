#include "lemo/common/wire_namespace.hpp"
#pragma once
#include <values.pb.h>
#include "lemo/common/schema.hpp"
#include "lemo/transport/endpoint.hpp"
namespace lemo::protobuf {
wire::DataType to_wire(const DataType &value);
DataType from_wire(const wire::DataType &value);
wire::ColumnField to_wire(const ColumnField &value);
ColumnField from_wire(const wire::ColumnField &value);
wire::Endpoint to_wire(const Endpoint &value);
Endpoint from_wire(const wire::Endpoint &value);
}
