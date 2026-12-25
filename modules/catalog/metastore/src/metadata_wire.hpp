#include "lemo/common/wire_namespace.hpp"
#pragma once
#include "lemo/catalog/metadata_model.hpp"
#include "lemo/transport/value_wire.hpp"
#include <transport.pb.h>
namespace lemo::protobuf {
wire::MetadataTable to_wire(const MetadataTable &value);
MetadataTable from_wire(const wire::MetadataTable &value);
wire::MetadataCatalog to_wire(const MetadataCatalog &value);
MetadataCatalog from_wire(const wire::MetadataCatalog &value);
wire::MetadataNamespace to_wire(const MetadataNamespace &value);
MetadataNamespace from_wire(const wire::MetadataNamespace &value);
wire::MetadataTableInfo to_wire(const MetadataTableInfo &value);
MetadataTableInfo from_wire(const wire::MetadataTableInfo &value);
wire::MetadataPartitionField to_wire(const MetadataPartitionField &value);
MetadataPartitionField from_wire(const wire::MetadataPartitionField &value);
wire::MetadataPartitionSpec to_wire(const MetadataPartitionSpec &value);
MetadataPartitionSpec from_wire(const wire::MetadataPartitionSpec &value);
wire::MetadataLayout to_wire(const MetadataLayout &value);
MetadataLayout from_wire(const wire::MetadataLayout &value);
wire::MetadataCatalogDescription to_wire(const MetadataCatalogDescription &value);
MetadataCatalogDescription from_wire(const wire::MetadataCatalogDescription &value);
wire::MetadataTableDescription to_wire(const MetadataTableDescription &value);
MetadataTableDescription from_wire(const wire::MetadataTableDescription &value);
wire::MetadataRead to_wire(const MetadataRead &value);
wire::MetadataRead begin_read_reply(const MetadataRead &value, size_t *column_bytes = nullptr);
MetadataRead read_acquisition(const wire::MetadataRead &value);
MetadataRead from_wire(const wire::MetadataRead &value);
wire::MetadataFile to_wire(const MetadataFile &value);
MetadataFile from_wire(const wire::MetadataFile &value);
wire::MetadataWrite to_wire(const MetadataWrite &value);
MetadataWrite from_wire(const wire::MetadataWrite &value);
}
