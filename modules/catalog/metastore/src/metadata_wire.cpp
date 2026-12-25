#include "lemo/common/wire_namespace.hpp"
#include "metadata_wire.hpp"
#include "lemo/catalog/managed_types.hpp"
#include "lemo/common/statistics.hpp"
#include <algorithm>
#include <set>
namespace lemo::protobuf {
template <typename Type>
static wire::ColumnField table_field_to_wire(const TypedField<Type> &field) {
    validate_table_scalar(field.type);
    return to_wire(field);
}
wire::MetadataTable to_wire(const MetadataTable &value) {
    wire::MetadataTable result;
    result.set_catalog(value.catalog);
    result.set_ns(value.ns);
    result.set_name(value.name);
    return result;
}
MetadataTable from_wire(const wire::MetadataTable &value) {
    MetadataTable result;
    result.catalog=value.catalog();
    result.ns=value.ns();
    result.name=value.name();
    return result;
}
wire::MetadataCatalog to_wire(const MetadataCatalog &value) {
    wire::MetadataCatalog result;
    result.set_id(value.id);
    result.set_name(value.name);
    result.set_type(value.type);
    result.set_warehouse(value.warehouse);
    result.set_configuration_version(value.configuration_version);
    result.set_managed(value.managed);
    return result;
}
MetadataCatalog from_wire(const wire::MetadataCatalog &value) {
    MetadataCatalog result;
    result.id=value.id();
    result.name=value.name();
    result.type=value.type();
    result.warehouse=value.warehouse();
    result.configuration_version=value.configuration_version();
    result.managed=value.managed();
    return result;
}
wire::MetadataNamespace to_wire(const MetadataNamespace &value) {
    wire::MetadataNamespace result;
    result.set_catalog(value.catalog);
    result.set_name(value.name);
    for(const auto &item:value.properties)(*result.mutable_properties())[item.first]=item.second;
    return result;
}
MetadataNamespace from_wire(const wire::MetadataNamespace &value) {
    MetadataNamespace result;
    result.catalog=value.catalog();
    result.name=value.name();
    for(const auto &item:value.properties())result.properties.emplace(item.first,item.second);
    return result;
}
wire::MetadataTableInfo to_wire(const MetadataTableInfo &value) {
    validate_catalog_storage(value.schema, value.storage_schema);
    wire::MetadataTableInfo result;
    *result.mutable_table()=to_wire(value.table);
    result.set_table_id(value.table_id);
    result.set_format(value.format);
    result.set_ownership(value.ownership);
    result.set_metadata(value.metadata);
    result.set_location(value.location);
    result.set_revision(value.revision);
    result.set_snapshot(value.snapshot);
    result.set_schema_id(value.schema_id);
    for (const auto &field : value.schema) *result.add_schema() = table_field_to_wire(field);
    for (const auto &field : value.storage_schema) *result.add_storage_schema() = table_field_to_wire(field);
    return result;
}
MetadataTableInfo from_wire(const wire::MetadataTableInfo &value) {
    MetadataTableInfo result;
    result.table=from_wire(value.table());
    result.table_id=value.table_id();
    result.format=value.format();
    result.ownership=value.ownership();
    result.metadata=value.metadata();
    result.location=value.location();
    result.revision=value.revision();
    result.snapshot=value.snapshot();
    result.schema_id=value.schema_id();
    for (const auto &field : value.schema())
        result.schema.push_back(from_wire(field));
    for (const auto &field : value.storage_schema())
        result.storage_schema.push_back(storage_from_wire(field));
    validate_catalog_storage(result.schema, result.storage_schema);
    return result;
}
wire::MetadataPartitionField to_wire(const MetadataPartitionField &value) {
    wire::MetadataPartitionField result;
    result.set_source_id(value.source_id);
    result.set_field_id(value.field_id);
    result.set_name(value.name);
    result.set_transform(value.transform);
    return result;
}
MetadataPartitionField from_wire(const wire::MetadataPartitionField &value) {
    MetadataPartitionField result;
    result.source_id=value.source_id();
    result.field_id=value.field_id();
    result.name=value.name();
    result.transform=value.transform();
    return result;
}
wire::MetadataPartitionSpec to_wire(const MetadataPartitionSpec &value) {
    wire::MetadataPartitionSpec result;
    result.set_spec_id(value.spec_id);
    for(const auto &item:value.fields)*result.add_fields()=to_wire(item);
    return result;
}
MetadataPartitionSpec from_wire(const wire::MetadataPartitionSpec &value) {
    MetadataPartitionSpec result;
    result.spec_id=value.spec_id();
    for(const auto &item:value.fields())result.fields.push_back(from_wire(item));
    return result;
}
wire::MetadataLayout to_wire(const MetadataLayout &value) {
    wire::MetadataLayout result;
    result.set_default_spec_id(value.default_spec_id);
    for(const auto &item:value.specs)*result.add_specs()=to_wire(item);
    return result;
}
MetadataLayout from_wire(const wire::MetadataLayout &value) {
    MetadataLayout result;
    result.default_spec_id=value.default_spec_id();
    for(const auto &item:value.specs())result.specs.push_back(from_wire(item));
    return result;
}
wire::MetadataCatalogDescription to_wire(const MetadataCatalogDescription &value) {
    wire::MetadataCatalogDescription result;
    *result.mutable_catalog()=to_wire(value.catalog);
    result.set_kind(value.kind);
    for(const auto &item:value.capabilities)result.add_capabilities(item);
    return result;
}
MetadataCatalogDescription from_wire(const wire::MetadataCatalogDescription &value) {
    MetadataCatalogDescription result;
    result.catalog=from_wire(value.catalog());
    result.kind=value.kind();
    for(const auto &item:value.capabilities())result.capabilities.push_back(item);
    return result;
}
wire::MetadataTableDescription to_wire(const MetadataTableDescription &value) {
    wire::MetadataTableDescription result;
    *result.mutable_table()=to_wire(value.table);
    result.set_source_identity(value.source_identity);
    result.set_definition_version(value.definition_version);
    *result.mutable_layout()=to_wire(value.layout);
    for(const auto &item:value.capabilities)result.add_capabilities(item);
    return result;
}
MetadataTableDescription from_wire(const wire::MetadataTableDescription &value) {
    MetadataTableDescription result;
    result.table=from_wire(value.table());
    result.source_identity=value.source_identity();
    result.definition_version=value.definition_version();
    result.layout=from_wire(value.layout());
    for(const auto &item:value.capabilities())result.capabilities.push_back(item);
    return result;
}
wire::MetadataRead to_wire(const MetadataRead &value) {
    validate_catalog_storage(value.schema, value.storage_schema);
    wire::MetadataRead result;
    *result.mutable_table()=to_wire(value.table);
    result.set_transaction_id(value.transaction_id);
    result.set_table_id(value.table_id);
    result.set_metadata(value.metadata);
    result.set_snapshot(value.snapshot);
    result.set_revision(value.revision);
    result.set_schema_id(value.schema_id);
    for (const auto &field : value.schema) *result.add_schema() = table_field_to_wire(field);
    for(const auto &item:value.files)result.add_files(item);
    if (value.deleted_rows) result.set_deleted_rows(*value.deleted_rows);
    if (value.selected_file_rows) result.set_selected_file_rows(*value.selected_file_rows);
    if (value.file_bytes.size() == value.files.size())
        for (auto size : value.file_bytes) result.add_file_bytes(size);
    if (!value.pinned_iceberg_uuid.empty()) result.set_pinned_iceberg_uuid(value.pinned_iceberg_uuid);
    for (const auto &field : value.storage_schema) *result.add_storage_schema() = table_field_to_wire(field);
    return result;
}
wire::MetadataRead begin_read_reply(const MetadataRead &value, size_t *column_bytes) {
    auto result = to_wire(value);
    if (value.whole_table_ndv_absent) {
        // Leave transport framing headroom untouched. An optional hint must
        // never push an otherwise deliverable file list over the limit.
        result.set_whole_table_ndv_absent(true);
        if (result.ByteSizeLong() > 8 * 1024 * 1024) result.clear_whole_table_ndv_absent();
    }
    if (column_bytes) *column_bytes = 0;
    if (value.selected_file_rows && !value.files.empty() && !value.manifest_columns.empty() &&
            value.manifest_columns.size() <= max_manifest_columns) {
        const auto before = column_bytes ? result.ByteSizeLong() : 0;
        for (const auto &column : value.manifest_columns) {
            auto *item = result.add_manifest_columns();
            item->set_field_id(column.field_id);
            if (column.null_count) item->set_null_count(*column.null_count);
            if (column.minimum && column.maximum) {
                item->set_minimum(*column.minimum);
                item->set_maximum(*column.maximum);
            }
        }
        const auto after = result.ByteSizeLong();
        if (after > 8 * 1024 * 1024) result.clear_manifest_columns();
        else if (column_bytes) *column_bytes = after - before;
    }
    return result;
}
MetadataRead read_acquisition(const wire::MetadataRead &value) {
    auto read = from_wire(value);
    read.whole_table_ndv_absent = value.whole_table_ndv_absent();
    if (!read.selected_file_rows || !*read.selected_file_rows || read.files.empty() ||
            !read.pinned_iceberg_uuid.empty() || read.schema.size() > max_manifest_columns ||
            size_t(value.manifest_columns_size()) > read.schema.size()) return read;
    std::set<uint32_t> seen;
    for (const auto &item : value.manifest_columns()) {
        const auto field = std::find_if(read.schema.begin(), read.schema.end(),
            [&](const auto &f) { return f.id == item.field_id(); });
        if (!item.field_id() || field == read.schema.end() || !seen.insert(item.field_id()).second) {
            read.manifest_columns.clear();
            return read;
        }
        MetadataColumnSummary column{field->id};
        if (item.has_null_count()) {
            if (item.null_count() > *read.selected_file_rows || (!field->nullable && item.null_count())) continue;
            column.null_count = item.null_count();
        }
        if (item.has_minimum() && item.has_maximum() && column.null_count != read.selected_file_rows &&
                statistics_valid_range(field->type, item.minimum(), item.maximum())) {
            column.minimum = item.minimum();
            column.maximum = item.maximum();
        }
        if (column.null_count || column.minimum) read.manifest_columns.push_back(column);
    }
    return read;
}
MetadataRead from_wire(const wire::MetadataRead &value) {
    MetadataRead result;
    result.table=from_wire(value.table());
    result.transaction_id=value.transaction_id();
    result.table_id=value.table_id();
    result.metadata=value.metadata();
    result.snapshot=value.snapshot();
    result.revision=value.revision();
    result.schema_id=value.schema_id();
    for (const auto &field : value.schema())
        result.schema.push_back(from_wire(field));
    for(const auto &item:value.files())result.files.push_back(item);
    if (value.has_deleted_rows()) result.deleted_rows=value.deleted_rows();
    result.pinned_iceberg_uuid=value.pinned_iceberg_uuid();
    if (value.has_selected_file_rows()) result.selected_file_rows = value.selected_file_rows();
    if (value.file_bytes_size() == value.files_size())
        result.file_bytes.assign(value.file_bytes().begin(), value.file_bytes().end());
    for (const auto &field : value.storage_schema())
        result.storage_schema.push_back(storage_from_wire(field));
    validate_catalog_storage(result.schema, result.storage_schema);
    return result;
}
wire::MetadataFile to_wire(const MetadataFile &value) {
    wire::MetadataFile result;
    result.set_query(value.query);
    result.set_stage(value.stage);
    result.set_task(value.task);
    result.set_attempt(value.attempt);
    result.set_path(value.path);
    result.set_rows(value.rows);
    result.set_bytes(value.bytes);
    result.set_sha256(value.sha256);
    if (value.matched_rows) result.set_matched_rows(*value.matched_rows);
    if (value.position_delete) {
        if (value.matched_rows)
            throw MetadataError(MetadataErrorCode::Validation, "position delete files cannot carry UPDATE match counts");
        auto deletion = *value.position_delete;
        normalize_position_delete_references(deletion);
        for (const auto &path : deletion.referenced_data_files)
            result.mutable_position_delete()->add_referenced_data_files(path);
    }
    return result;
}
MetadataFile from_wire(const wire::MetadataFile &value) {
    MetadataFile result;
    result.query=value.query();
    result.stage=value.stage();
    result.task=value.task();
    result.attempt=value.attempt();
    result.path=value.path();
    result.rows=value.rows();
    result.bytes=value.bytes();
    result.sha256=value.sha256();
    if (value.has_matched_rows()) result.matched_rows=value.matched_rows();
    if (value.has_position_delete()) {
        if (result.matched_rows)
            throw MetadataError(MetadataErrorCode::Validation, "position delete files cannot carry UPDATE match counts");
        const auto &paths = value.position_delete().referenced_data_files();
        auto &deletion = result.position_delete.emplace();
        deletion.referenced_data_files.assign(paths.begin(), paths.end());
        normalize_position_delete_references(deletion);
    }
    return result;
}
wire::MetadataWrite to_wire(const MetadataWrite &value) {
    validate_metadata_row_delta(value);
    wire::MetadataWrite result;
    *result.mutable_table()=to_wire(value.table);
    result.set_operation(value.operation);
    result.set_query(value.query);
    result.set_table_id(value.table_id);
    result.set_base_metadata(value.base_metadata);
    result.set_pg_receipt(value.pg_receipt);
    result.set_cow_update(value.cow_update);
    if (value.cow_delete) {
        result.mutable_cow_delete()->set_field_id(value.cow_delete->field_id);
        result.mutable_cow_delete()->set_value(value.cow_delete->value);
        result.set_cow_delete_schema_id(value.schema_id);
    }
    result.set_overwrite(value.overwrite);
    // An older service must reject this request at Schema validation.
    result.set_schema_id(value.row_delta || value.cow_delete || value.is_partition_overwrite() ||
        value.rewrite_partition || !value.rewrite_files.empty() ? -1 : value.schema_id);
    if (value.row_delta) {
        auto *delta = result.mutable_row_delta();
        delta->set_command(static_cast<wire::MetadataRowDelta::Command>(value.row_delta->command));
        delta->set_base_snapshot(value.row_delta->base_snapshot);
        delta->set_schema_id(value.schema_id);
    }
    if (value.rewrite_partition || !value.rewrite_files.empty()) {
        result.set_rewrite_schema_id(value.rewrite_partition ? -1 : value.schema_id);
        if (value.rewrite_partition) {
            auto *partition = result.mutable_rewrite_partition();
            partition->set_value(*value.rewrite_partition);
            partition->set_schema_id(value.schema_id);
        }
        for (const auto &file : value.rewrite_files) result.add_rewrite_files(file);
    }
    if (value.overwrite_values) {
        if (value.overwrite_partition || value.overwrite_partitions || value.cow_delete ||
            value.rewrite_partition || !value.rewrite_files.empty() || !value.overwrite)
            throw MetadataError(MetadataErrorCode::Validation, "invalid typed overwrite envelope");
        auto scope = *value.overwrite_values;
        normalize_overwrite_values(scope);
        auto *partition = result.mutable_partition_values_overwrite();
        partition->set_schema_id(value.schema_id);
        partition->set_source_id(scope.source_id);
        for (const auto &key : scope.values) {
            auto *item = partition->add_values();
            if (key) item->set_value(*key);
        }
    } else if (value.overwrite_partitions) {
        if (value.overwrite_partition)
            throw MetadataError(MetadataErrorCode::Validation, "partition overwrite envelopes are mutually exclusive");
        auto values = *value.overwrite_partitions;
        normalize_overwrite_partitions(values);
        auto *partition = result.mutable_partition_set_overwrite();
        partition->set_schema_id(value.schema_id);
        for (auto key : values) partition->add_values(key);
    } else if (value.overwrite_partition) {
        auto *partition = result.mutable_partition_overwrite();
        partition->set_value(*value.overwrite_partition);
        partition->set_schema_id(value.schema_id);
    }
    for (const auto &field : value.schema) *result.add_schema() = table_field_to_wire(field);
    return result;
}
MetadataWrite from_wire(const wire::MetadataWrite &value) {
    MetadataWrite result;
    result.table=from_wire(value.table());
    result.operation=value.operation();
    result.query=value.query();
    result.table_id=value.table_id();
    result.base_metadata=value.base_metadata();
    result.pg_receipt=value.pg_receipt();
    result.cow_update=value.cow_update();
    if (result.cow_update && !value.has_cow_delete())
        throw MetadataError(MetadataErrorCode::Validation, "UPDATE requires an equality predicate");
    result.overwrite=value.overwrite();
    result.schema_id=value.schema_id();
    if (value.has_partition_values_overwrite()) {
        if (value.schema_id() != -1 || !value.overwrite() || value.has_partition_overwrite() ||
            value.has_partition_set_overwrite() || value.has_cow_delete() ||
            value.has_rewrite_partition() || !value.rewrite_files().empty())
            throw MetadataError(MetadataErrorCode::Validation, "invalid typed overwrite envelope");
        const auto &partition = value.partition_values_overwrite();
        if (static_cast<size_t>(partition.values_size()) > metadata_overwrite_partition_limit)
            throw MetadataError(MetadataErrorCode::Validation, "too many partition overwrite values");
        auto &scope = result.overwrite_values.emplace();
        scope.source_id = partition.source_id();
        for (const auto &key : partition.values())
            scope.values.push_back(key.has_value() ? std::optional<std::string>(key.value()) : std::nullopt);
        normalize_overwrite_values(scope);
        result.schema_id = partition.schema_id();
    }
    if (value.has_rewrite_partition() || !value.rewrite_files().empty()) {
        if (value.schema_id() != -1 || value.overwrite() || value.has_cow_delete() || value.pg_receipt() ||
            value.has_partition_overwrite() || value.has_partition_set_overwrite() ||
            value.rewrite_files_size() < 2 || value.rewrite_files_size() > 32)
            throw MetadataError(MetadataErrorCode::Validation, "invalid rewrite envelope");
        result.schema_id = value.rewrite_schema_id();
        if (value.has_rewrite_partition()) {
            if (result.schema_id != -1 || !value.rewrite_partition().has_value())
                throw MetadataError(MetadataErrorCode::Validation, "rewrite requires an explicit partition value");
            result.rewrite_partition = value.rewrite_partition().value();
            result.schema_id = value.rewrite_partition().schema_id();
        }
        result.rewrite_files.assign(value.rewrite_files().begin(), value.rewrite_files().end());
        std::sort(result.rewrite_files.begin(), result.rewrite_files.end());
        if (std::adjacent_find(result.rewrite_files.begin(), result.rewrite_files.end()) != result.rewrite_files.end())
            throw MetadataError(MetadataErrorCode::Validation, "rewrite file paths must be distinct");
    }
    if (value.has_cow_delete()) {
        if (value.schema_id() != -1 || value.overwrite() || value.has_partition_overwrite() || value.has_partition_set_overwrite())
            throw MetadataError(MetadataErrorCode::Validation, "invalid COW DELETE envelope");
        result.cow_delete = MetadataIntegerEquality{value.cow_delete().field_id(), value.cow_delete().value()};
        result.schema_id = value.cow_delete_schema_id();
    }
    if (value.has_partition_overwrite() || value.has_partition_set_overwrite()) {
        if (value.schema_id() != -1 || !value.overwrite() ||
            (value.has_partition_overwrite() && value.has_partition_set_overwrite()))
            throw MetadataError(MetadataErrorCode::Validation, "invalid partition overwrite envelope");
    }
    if (value.has_partition_set_overwrite()) {
        const auto &partition = value.partition_set_overwrite();
        const auto &keys = partition.values();
        if (static_cast<size_t>(keys.size()) > metadata_overwrite_partition_limit)
            throw MetadataError(MetadataErrorCode::Validation, "too many partition overwrite values");
        auto &values = result.overwrite_partitions.emplace(keys.begin(), keys.end());
        normalize_overwrite_partitions(values);
        result.schema_id = partition.schema_id();
    } else if (value.has_partition_overwrite()) {
        if (!value.partition_overwrite().has_value())
            throw MetadataError(MetadataErrorCode::Validation, "partition overwrite requires an explicit value");
        result.overwrite_partition = value.partition_overwrite().value();
        result.schema_id = value.partition_overwrite().schema_id();
    }
    if (value.has_row_delta()) {
        if (value.schema_id() != -1)
            throw MetadataError(MetadataErrorCode::Validation, "row delta must fence legacy metadata services");
        const auto &delta = value.row_delta();
        if (!delta.has_base_snapshot() || !delta.has_schema_id())
            throw MetadataError(MetadataErrorCode::Validation, "row delta requires a fixed snapshot and Schema ID");
        result.row_delta = MetadataRowDelta{static_cast<IcebergRowWriteCommand>(delta.command()), delta.base_snapshot()};
        result.schema_id = delta.schema_id();
    }
    validate_metadata_row_delta(result);
    for (const auto &field : value.schema()) result.schema.push_back(from_wire(field));
    return result;
}
}
