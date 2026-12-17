#include "lemo/catalog/managed_types.hpp"
#pragma once
#include "provider.hpp"
#include <iceberg/table_metadata.h>
#include <iceberg/partition_spec.h>
#include <iceberg/transform.h>
namespace lemo::metadata::provider_description_detail {
template <class T> T take(iceberg::Result<T> value) {
    if (value) return std::move(*value);
    MetadataErrorCode code = MetadataErrorCode::Validation;
    switch (value.error().kind) {
    case iceberg::ErrorKind::kIOError: code = MetadataErrorCode::IO; break;
    case iceberg::ErrorKind::kNotFound:
    case iceberg::ErrorKind::kNoSuchNamespace:
    case iceberg::ErrorKind::kNoSuchTable: code = MetadataErrorCode::NotFound; break;
    default: break;
    }
    throw MetadataError(code, value.error().message);
}
}
namespace lemo::metadata::provider_description_detail {
inline MetadataTableDescription read(InternalIcebergProvider::DescriptionRead prepared, const std::function<void()> &cancelled = {}) {
    if (cancelled) cancelled();
    auto md = take(iceberg::TableMetadataUtil::Read(*prepared.io, prepared.description.table.metadata));
    auto result = std::move(prepared.description);
    auto &info = result.table;
    info.location = md->location;
    info.snapshot = md->current_snapshot_id > 0 ? md->current_snapshot_id : 0;
    info.schema_id = md->current_schema_id;
    if (prepared.schema) {
        auto current = take(md->Schema());
        info.schema = iceberg_public_schema(*current);
        const auto storage_schema=iceberg_public_schema(*current,false);
        if (storage_schema!=managed_storage_schema(info.schema)) info.storage_schema=storage_schema;
    }
    result.source_identity = md->table_uuid;
    result.definition_version = info.metadata;
    result.layout.default_spec_id = md->default_spec_id;
    for (const auto &spec : md->partition_specs) {
        MetadataPartitionSpec value; value.spec_id = spec->spec_id();
        for (const auto &field : spec->fields())
            value.fields.push_back({field.source_id(), field.field_id(), std::string(field.name()),
                                    field.transform()->ToString()});
        result.layout.specs.push_back(std::move(value));
    }
    result.capabilities = {"table.describe", "layout.describe"};
    return result;
}
} // namespace lemo::metadata::provider_description_detail
