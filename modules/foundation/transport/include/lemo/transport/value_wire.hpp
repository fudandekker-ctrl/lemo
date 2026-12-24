#include "lemo/common/wire_namespace.hpp"
#pragma once
#include <values.pb.h>
#include "lemo/common/schema.hpp"
#include "lemo/transport/endpoint.hpp"
namespace lemo::protobuf {
wire::DataType to_wire(const StorageType &value);
StorageType storage_from_wire(const wire::DataType &value);
wire::ColumnField to_wire(const StorageField &value);
StorageField storage_from_wire(const wire::ColumnField &value);
wire::DataType to_wire(const LogicalType &value);
LogicalType from_wire(const wire::DataType &value);
wire::ColumnField to_wire(const LogicalField &value);
LogicalField from_wire(const wire::ColumnField &value);
wire::Endpoint to_wire(const Endpoint &value);
Endpoint from_wire(const wire::Endpoint &value);
}
