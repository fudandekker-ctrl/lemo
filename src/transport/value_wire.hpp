#pragma once
#include <values.pb.h>
#include "cspark/common/schema.hpp"
#include "cspark/transport/endpoint.hpp"
namespace cspark::protobuf {
wire::DataType to_wire(const DataType &value);
DataType from_wire(const wire::DataType &value);
wire::ColumnField to_wire(const ColumnField &value);
ColumnField from_wire(const wire::ColumnField &value);
wire::Endpoint to_wire(const Endpoint &value);
Endpoint from_wire(const wire::Endpoint &value);
}
