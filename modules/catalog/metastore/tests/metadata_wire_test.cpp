#include "gtest_runner.hpp"
#include "../src/metadata_wire.hpp"
#include <limits>

namespace {
using namespace lemo;
namespace codec = lemo::protobuf;
const LogicalSchema amount_schema{{9, "amount", {LogicalTypeId::Decimal, 18, 3}, true}};
MetadataWrite write() {
    MetadataWrite value;
    value.table = {"warehouse", "analytics", "orders"}; value.operation = "op"; value.query = "query";
    value.table_id = "table-id"; value.base_metadata = "/metadata/base"; value.schema_id = 7;
    value.schema = amount_schema;
    return value;
}
wire::MetadataWrite wire_write() {
    wire::MetadataWrite value;
    value.mutable_table()->set_catalog("warehouse"); value.mutable_table()->set_ns("analytics"); value.mutable_table()->set_name("orders");
    value.set_operation("op"); value.set_query("query"); value.set_table_id("table-id"); value.set_base_metadata("/metadata/base"); value.set_schema_id(7);
    auto *field = value.add_schema(); field->set_id(9); field->set_name("amount"); field->set_nullable(true);
    field->mutable_type()->set_kind(wire::TYPEKIND_DECIMAL); field->mutable_type()->set_precision(18); field->mutable_type()->set_scale(3);
    return value;
}
void expect_write(const MetadataWrite &value) {
    EXPECT_EQ(value.table.catalog, "warehouse"); EXPECT_EQ(value.table.ns, "analytics"); EXPECT_EQ(value.table.name, "orders");
    EXPECT_EQ(value.operation, "op"); EXPECT_EQ(value.query, "query"); EXPECT_EQ(value.table_id, "table-id");
    EXPECT_EQ(value.base_metadata, "/metadata/base"); EXPECT_EQ(value.schema_id, 7); EXPECT_EQ(value.schema, write().schema);
}
template<class Action>
void validation(Action action) {
    try { action(); FAIL() << "expected metadata validation"; }
    catch (const MetadataError &error) { EXPECT_EQ(error.code, MetadataErrorCode::Validation); }
}
TEST(MetadataWire, WritePreservesDecimalParametersAndRejectsInternalTaskLists) {
    const auto encoded = codec::to_wire(write());
    ASSERT_EQ(encoded.schema_size(), 1);
    const auto &field = encoded.schema(0);
    EXPECT_EQ(field.id(), 9u);
    EXPECT_EQ(field.name(), "amount");
    EXPECT_TRUE(field.nullable());
    EXPECT_EQ(field.type().kind(), wire::TYPEKIND_DECIMAL);
    EXPECT_EQ(field.type().precision(), 18u);
    EXPECT_EQ(field.type().scale(), 3u);
    auto message = wire_write();
    EXPECT_EQ(codec::from_wire(message).schema, amount_schema);
    auto *type = message.mutable_schema(0)->mutable_type();
    type->Clear();
    type->set_kind(wire::TYPEKIND_INTERNAL_LIST);
    type->add_children()->set_kind(wire::TYPEKIND_BIGINT);
    EXPECT_THROW(codec::from_wire(message), std::invalid_argument);
}

TEST(MetadataWire, CatalogAndNamespacePreserveAllIndependentFields) {
    MetadataCatalog catalog{"id", "name", "iceberg", "s3://warehouse", 4294967301LL, false};
    const auto encoded = codec::to_wire(catalog);
    EXPECT_EQ(encoded.id(), "id"); EXPECT_EQ(encoded.name(), "name"); EXPECT_EQ(encoded.type(), "iceberg");
    EXPECT_EQ(encoded.warehouse(), "s3://warehouse"); EXPECT_EQ(encoded.configuration_version(), 4294967301LL); EXPECT_FALSE(encoded.managed());
    wire::MetadataCatalog independent;
    independent.set_id("id"); independent.set_name("name"); independent.set_type("iceberg"); independent.set_warehouse("s3://warehouse"); independent.set_configuration_version(4294967301LL); independent.set_managed(false);
    const auto decoded = codec::from_wire(independent);
    EXPECT_EQ(decoded.id, "id"); EXPECT_EQ(decoded.name, "name"); EXPECT_EQ(decoded.type, "iceberg");
    EXPECT_EQ(decoded.warehouse, "s3://warehouse"); EXPECT_EQ(decoded.configuration_version, 4294967301LL); EXPECT_FALSE(decoded.managed);
    const MetadataNamespace ns{"warehouse", "analytics", {{"z", "last"}, {"a", "first"}}};
    const auto wire_ns = codec::to_wire(ns);
    EXPECT_EQ(wire_ns.catalog(), "warehouse"); EXPECT_EQ(wire_ns.name(), "analytics"); ASSERT_EQ(wire_ns.properties_size(), 2);
    EXPECT_EQ(wire_ns.properties().at("a"), "first"); EXPECT_EQ(wire_ns.properties().at("z"), "last");
    wire::MetadataNamespace message; message.set_catalog("warehouse"); message.set_name("analytics"); (*message.mutable_properties())["a"] = "first"; (*message.mutable_properties())["z"] = "last";
    const auto result = codec::from_wire(message);
    EXPECT_EQ(result.catalog, ns.catalog); EXPECT_EQ(result.name, ns.name); EXPECT_EQ(result.properties, ns.properties);
}
TEST(MetadataWire, TableInfoKeepsDistinctIdentityRevisionSnapshotAndSchemaCoordinates) {
    MetadataTableInfo value;
    value.table = {"catalog", "ns", "name"}; value.table_id = "id"; value.format = "iceberg"; value.ownership = "managed";
    value.metadata = "/metadata"; value.location = "/data"; value.revision = 4294967301LL; value.snapshot = 8294967301LL;
    value.schema_id = 19; value.schema = amount_schema;
    const auto encoded = codec::to_wire(value);
    EXPECT_EQ(encoded.table().catalog(), "catalog"); EXPECT_EQ(encoded.table().ns(), "ns"); EXPECT_EQ(encoded.table().name(), "name");
    EXPECT_EQ(encoded.table_id(), "id"); EXPECT_EQ(encoded.format(), "iceberg"); EXPECT_EQ(encoded.ownership(), "managed");
    EXPECT_EQ(encoded.metadata(), "/metadata"); EXPECT_EQ(encoded.location(), "/data"); EXPECT_EQ(encoded.revision(), 4294967301LL);
    EXPECT_EQ(encoded.snapshot(), 8294967301LL); EXPECT_EQ(encoded.schema_id(), 19); ASSERT_EQ(encoded.schema_size(), 1);
    EXPECT_EQ(encoded.schema(0).id(), 9u); EXPECT_EQ(encoded.schema(0).type().precision(), 18u); EXPECT_EQ(encoded.schema(0).type().scale(), 3u);
    wire::MetadataTableInfo input;
    input.mutable_table()->set_catalog("catalog"); input.mutable_table()->set_ns("ns"); input.mutable_table()->set_name("name");
    input.set_table_id("id"); input.set_format("iceberg"); input.set_ownership("managed"); input.set_metadata("/metadata"); input.set_location("/data");
    input.set_revision(4294967301LL); input.set_snapshot(8294967301LL); input.set_schema_id(19); *input.add_schema() = wire_write().schema(0);
    const auto output = codec::from_wire(input);
    EXPECT_EQ(output.table.catalog, "catalog"); EXPECT_EQ(output.table.ns, "ns"); EXPECT_EQ(output.table.name, "name");
    EXPECT_EQ(output.table_id, "id"); EXPECT_EQ(output.format, "iceberg"); EXPECT_EQ(output.ownership, "managed");
    EXPECT_EQ(output.metadata, "/metadata"); EXPECT_EQ(output.location, "/data"); EXPECT_EQ(output.revision, 4294967301LL);
    EXPECT_EQ(output.snapshot, 8294967301LL); EXPECT_EQ(output.schema_id, 19); EXPECT_EQ(output.schema, amount_schema);
}
TEST(MetadataWire, ReadKeepsPinnedTimeCarrierAndRejectsTaskOnlyLists) {
    wire::MetadataRead input;
    auto *field = input.add_schema();
    field->set_id(17);
    field->set_name("time_of_day");
    field->set_nullable(false);
    field->mutable_type()->set_kind(wire::TYPEKIND_TIME);
    *input.add_storage_schema() = *field;
    input.mutable_storage_schema(0)->mutable_type()->set_kind(wire::TYPEKIND_BIGINT);
    const auto read = codec::from_wire(input);
    EXPECT_EQ(read.schema, (LogicalSchema{{17, "time_of_day", {LogicalTypeId::Time}, false}}));
    EXPECT_EQ(read.storage_schema, (StorageSchema{{17, "time_of_day", {StorageTypeId::BigInt}, false}}));
    const auto encoded = codec::to_wire(read);
    ASSERT_EQ(encoded.schema_size(), 1);
    ASSERT_EQ(encoded.storage_schema_size(), 1);
    EXPECT_EQ(encoded.schema(0).type().kind(), wire::TYPEKIND_TIME);
    EXPECT_EQ(encoded.storage_schema(0).type().kind(), wire::TYPEKIND_BIGINT);

    auto *type = input.mutable_storage_schema(0)->mutable_type();
    type->set_kind(wire::TYPEKIND_INTERNAL_LIST);
    type->add_children()->set_kind(wire::TYPEKIND_BIGINT);
    EXPECT_THROW(codec::from_wire(input), std::invalid_argument);
    *input.mutable_schema(0) = input.storage_schema(0);
    input.clear_storage_schema();
    EXPECT_THROW(codec::from_wire(input), std::invalid_argument);
}
TEST(MetadataWire, PinnedLayoutsRejectSwappedIdsAndIncompatibleCarriers) {
    const auto check_layout = [](auto message) {
        for (const auto &column : {std::pair{9, "left"}, std::pair{42, "right"}}) {
            auto *field = message.add_schema();
            field->set_id(column.first);
            field->set_name(column.second);
            field->set_nullable(true);
            field->mutable_type()->set_kind(wire::TYPEKIND_BIGINT);
        }
        EXPECT_NO_THROW(codec::from_wire(message));
        *message.mutable_storage_schema() = message.schema();
        EXPECT_NO_THROW(codec::from_wire(message));
        for (int mode = 0; mode < 5; ++mode) {
            SCOPED_TRACE(mode);
            auto bad = message;
            auto *first = bad.mutable_storage_schema(0);
            if (mode == 0) {
                first->set_id(42);
                bad.mutable_storage_schema(1)->set_id(9);
            }
            if (mode == 1) first->set_name("renamed");
            if (mode == 2) first->set_nullable(false);
            if (mode == 3) first->mutable_type()->set_kind(wire::TYPEKIND_TIME);
            if (mode == 4) bad.mutable_storage_schema()->RemoveLast();
            EXPECT_THROW(codec::from_wire(bad), std::invalid_argument);
        }
        auto bad = codec::from_wire(message);
        bad.storage_schema[0].type = {StorageTypeId::Integer};
        EXPECT_THROW(codec::to_wire(bad), std::invalid_argument);
    };
    check_layout(wire::MetadataTableInfo{});
    check_layout(wire::MetadataRead{});
}
TEST(MetadataWire, LayoutAndDescriptionsKeepHistoricalSpecsAndCapabilitiesInOrder) {
    MetadataLayout layout{8, {{8, {{9, 1001, "day", "day"}}}, {2, {{3, 1002, "bucket", "bucket[32]"}}}}};
    const auto encoded = codec::to_wire(layout);
    EXPECT_EQ(encoded.default_spec_id(), 8); ASSERT_EQ(encoded.specs_size(), 2);
    EXPECT_EQ(encoded.specs(0).spec_id(), 8); EXPECT_EQ(encoded.specs(1).spec_id(), 2);
    ASSERT_EQ(encoded.specs(0).fields_size(), 1); ASSERT_EQ(encoded.specs(1).fields_size(), 1);
    EXPECT_EQ(encoded.specs(0).fields(0).source_id(), 9); EXPECT_EQ(encoded.specs(0).fields(0).field_id(), 1001);
    EXPECT_EQ(encoded.specs(0).fields(0).name(), "day"); EXPECT_EQ(encoded.specs(0).fields(0).transform(), "day");
    EXPECT_EQ(encoded.specs(1).fields(0).transform(), "bucket[32]");
    wire::MetadataTableDescription message;
    message.set_source_identity("source"); message.set_definition_version("definition"); message.add_capabilities("z"); message.add_capabilities("a"); message.add_capabilities("z");
    message.mutable_layout()->set_default_spec_id(8);
    auto *spec = message.mutable_layout()->add_specs(); spec->set_spec_id(2);
    auto *field = spec->add_fields(); field->set_source_id(3); field->set_field_id(1002); field->set_name("bucket"); field->set_transform("future-transform");
    const auto decoded = codec::from_wire(message);
    EXPECT_EQ(decoded.source_identity, "source"); EXPECT_EQ(decoded.definition_version, "definition");
    EXPECT_EQ(decoded.capabilities, (MetadataCapabilities{"z", "a", "z"})); EXPECT_EQ(decoded.layout.default_spec_id, 8);
    ASSERT_EQ(decoded.layout.specs.size(), 1u); EXPECT_EQ(decoded.layout.specs[0].spec_id, 2);
    ASSERT_EQ(decoded.layout.specs[0].fields.size(), 1u); EXPECT_EQ(decoded.layout.specs[0].fields[0].source_id, 3);
    EXPECT_EQ(decoded.layout.specs[0].fields[0].field_id, 1002); EXPECT_EQ(decoded.layout.specs[0].fields[0].name, "bucket"); EXPECT_EQ(decoded.layout.specs[0].fields[0].transform, "future-transform");
    MetadataCatalogDescription native; native.kind = "internal"; native.catalog.id = "catalog-id"; native.capabilities = {"z", "a"};
    const auto wire_description = codec::to_wire(native);
    EXPECT_EQ(wire_description.catalog().id(), "catalog-id"); EXPECT_EQ(wire_description.kind(), "internal");
    ASSERT_EQ(wire_description.capabilities_size(), 2); EXPECT_EQ(wire_description.capabilities(0), "z"); EXPECT_EQ(wire_description.capabilities(1), "a");
    wire::MetadataCatalogDescription independent; independent.set_kind("external"); independent.mutable_catalog()->set_id("external-id"); independent.add_capabilities("read");
    const auto result = codec::from_wire(independent); EXPECT_EQ(result.catalog.id, "external-id"); EXPECT_EQ(result.kind, "external"); EXPECT_EQ(result.capabilities, (MetadataCapabilities{"read"}));
    MetadataTableDescription description; description.source_identity = "source"; description.definition_version = "definition"; description.layout = layout; description.capabilities = {"read", "write"}; description.table.table_id = "table-id";
    const auto described = codec::to_wire(description); EXPECT_EQ(described.source_identity(), "source"); EXPECT_EQ(described.definition_version(), "definition"); EXPECT_EQ(described.table().table_id(), "table-id"); EXPECT_EQ(described.layout().specs_size(), 2); EXPECT_EQ(described.capabilities(1), "write");
}
TEST(MetadataWire, ReadOptionalDeletedCountKeepsAbsentZeroMaximumAndPinnedIdentity) {
    MetadataRead value; value.table = {"catalog", "ns", "table"}; value.transaction_id = "tx"; value.table_id = "id";
    value.metadata = "/metadata"; value.snapshot = 4294967301LL; value.revision = 4294967302LL; value.schema_id = 7;
    value.schema = amount_schema; value.files = {"/z", "/a", "/z"}; value.pinned_iceberg_uuid = "pinned-uuid";
    EXPECT_FALSE(codec::to_wire(value).has_deleted_rows());
    for (auto count : {uint64_t{0}, std::numeric_limits<uint64_t>::max()}) {
        value.deleted_rows = count; const auto encoded = codec::to_wire(value);
        ASSERT_TRUE(encoded.has_deleted_rows()); EXPECT_EQ(encoded.deleted_rows(), count); EXPECT_EQ(encoded.pinned_iceberg_uuid(), "pinned-uuid");
        EXPECT_EQ(encoded.transaction_id(), "tx"); EXPECT_EQ(encoded.table_id(), "id"); EXPECT_EQ(encoded.metadata(), "/metadata"); EXPECT_EQ(encoded.table().catalog(), "catalog");
        EXPECT_EQ(encoded.snapshot(), 4294967301LL); EXPECT_EQ(encoded.revision(), 4294967302LL); EXPECT_EQ(encoded.schema_id(), 7); EXPECT_EQ(encoded.schema_size(), 1);
        ASSERT_EQ(encoded.files_size(), 3); EXPECT_EQ(encoded.files(0), "/z"); EXPECT_EQ(encoded.files(1), "/a"); EXPECT_EQ(encoded.files(2), "/z");
        wire::MetadataRead input; input.set_deleted_rows(count); input.set_pinned_iceberg_uuid("pin"); input.set_transaction_id("reply-tx"); input.set_table_id("reply-id"); input.set_metadata("/reply"); input.set_snapshot(23); input.set_revision(31); input.set_schema_id(9); input.add_files("/b"); input.add_files("/a"); *input.add_schema() = wire_write().schema(0);
        const auto output = codec::from_wire(input);
        EXPECT_EQ(output.deleted_rows, count); EXPECT_EQ(output.pinned_iceberg_uuid, "pin"); EXPECT_EQ(output.transaction_id, "reply-tx"); EXPECT_EQ(output.table_id, "reply-id"); EXPECT_EQ(output.metadata, "/reply"); EXPECT_EQ(output.snapshot, 23); EXPECT_EQ(output.revision, 31); EXPECT_EQ(output.schema_id, 9); EXPECT_EQ(output.schema, amount_schema); EXPECT_EQ(output.files, (std::vector<std::string>{"/b", "/a"}));
    }
    EXPECT_FALSE(codec::from_wire(wire::MetadataRead{}).deleted_rows);
}
TEST(MetadataWire, ColumnSummaryIsBoundedAndAcquisitionOnly) {
    MetadataRead read;
    read.schema = {{7, "key", {LogicalTypeId::BigInt}, true}, {4, "text", {LogicalTypeId::Varchar}, true}};
    read.files = {"a"};
    read.selected_file_rows = 10;
    read.manifest_columns = {{7, 0, -10, 0}, {4, 10}};
    const auto plain = codec::to_wire(read);
    EXPECT_TRUE(codec::read_acquisition(plain).manifest_columns.empty());
    size_t bytes = 0;
    auto reply = codec::begin_read_reply(read, &bytes);
    EXPECT_GT(bytes, 0u);
    EXPECT_EQ(bytes, reply.ByteSizeLong() - plain.ByteSizeLong());
    const auto received = codec::read_acquisition(reply);
    ASSERT_EQ(received.manifest_columns.size(), 2u);
    EXPECT_EQ(received.manifest_columns[0].null_count, 0);
    EXPECT_EQ(received.manifest_columns[0].minimum, -10);
    EXPECT_EQ(received.manifest_columns[0].maximum, 0);
    EXPECT_EQ(received.manifest_columns[1].null_count, 10);
    EXPECT_TRUE(codec::from_wire(reply).manifest_columns.empty());
    EXPECT_EQ(codec::to_wire(received).manifest_columns_size(), 0);
    reply.mutable_manifest_columns(0)->set_minimum(99);
    reply.mutable_manifest_columns(1)->set_null_count(11);
    const auto invalid = codec::read_acquisition(reply);
    ASSERT_EQ(invalid.manifest_columns.size(), 1u);
    EXPECT_FALSE(invalid.manifest_columns.front().minimum);
    EXPECT_EQ(invalid.manifest_columns.front().null_count, 0);
    reply.mutable_manifest_columns(1)->set_field_id(7);
    EXPECT_TRUE(codec::read_acquisition(reply).manifest_columns.empty());
}
TEST(MetadataWire, EmptyNdvHintNeverDisplacesTheReadFileList) {
    MetadataRead read;
    read.selected_file_rows = 1;
    EXPECT_FALSE(codec::begin_read_reply(read).whole_table_ndv_absent());
    read.whole_table_ndv_absent = true;
    EXPECT_TRUE(codec::begin_read_reply(read).whole_table_ndv_absent());
    EXPECT_FALSE(codec::to_wire(read).whole_table_ndv_absent());

    constexpr size_t payload = 8 * 1024 * 1024;
    constexpr size_t limit = payload + 1024;
    read.files.emplace_back(limit, 'a');
    const auto overhead = codec::to_wire(read).ByteSizeLong() - limit;
    for (const auto size : {limit, limit - 1}) {
        read.files.front().resize(size - overhead);
        const auto reply = codec::begin_read_reply(read);
        EXPECT_FALSE(reply.whole_table_ndv_absent());
        EXPECT_EQ(reply.ByteSizeLong(), size);
        ASSERT_EQ(reply.files_size(), 1);
        EXPECT_EQ(reply.files(0), read.files.front());
    }
    read.files.front().resize(payload - overhead - 2);
    read.manifest_columns = {{1, 0, -1, 1}};
    const auto reply = codec::begin_read_reply(read);
    EXPECT_TRUE(reply.whole_table_ndv_absent());
    EXPECT_EQ(reply.manifest_columns_size(), 0);
    EXPECT_EQ(reply.ByteSizeLong(), payload);
}
TEST(MetadataWire, SelectedFileRowsPreservesUnknownEmptyAndLargeCounts) {
    MetadataRead read;
    EXPECT_FALSE(codec::to_wire(read).has_selected_file_rows());
    read.files = {"one", "two"};
    read.file_bytes = {57, 4294967301ULL};
    EXPECT_EQ(codec::from_wire(codec::to_wire(read)).file_bytes, read.file_bytes);
    auto wrong = codec::to_wire(read);
    wrong.add_file_bytes(7);
    EXPECT_TRUE(codec::from_wire(wrong).file_bytes.empty());
    EXPECT_FALSE(codec::from_wire(wire::MetadataRead{}).selected_file_rows);
    for (auto rows : {uint64_t{0}, std::numeric_limits<uint64_t>::max()}) {
        read.selected_file_rows = rows;
        const auto encoded = codec::to_wire(read);
        ASSERT_TRUE(encoded.has_selected_file_rows());
        EXPECT_EQ(encoded.selected_file_rows(), rows);
        EXPECT_EQ(codec::from_wire(encoded).selected_file_rows, rows);
    }
}
TEST(MetadataWire, FileCoordinatesAndOptionalMatchCountsAreLossless) {
    MetadataFile value; value.query = "query"; value.stage = 7; value.task = 8; value.attempt = 9; value.path = "/file";
    value.rows = std::numeric_limits<uint64_t>::max(); value.bytes = 4294967301ULL; value.sha256 = "digest";
    EXPECT_FALSE(codec::to_wire(value).has_matched_rows());
    value.matched_rows = 0; const auto encoded = codec::to_wire(value);
    EXPECT_EQ(encoded.query(), "query"); EXPECT_EQ(encoded.stage(), 7u); EXPECT_EQ(encoded.task(), 8u); EXPECT_EQ(encoded.attempt(), 9u);
    EXPECT_EQ(encoded.path(), "/file"); EXPECT_EQ(encoded.rows(), std::numeric_limits<uint64_t>::max()); EXPECT_EQ(encoded.bytes(), 4294967301ULL); EXPECT_EQ(encoded.sha256(), "digest"); ASSERT_TRUE(encoded.has_matched_rows()); EXPECT_EQ(encoded.matched_rows(), 0u);
    wire::MetadataFile message; message.set_query("query"); message.set_stage(7); message.set_task(8); message.set_attempt(9); message.set_path("/file"); message.set_rows(std::numeric_limits<uint64_t>::max()); message.set_bytes(4294967301ULL); message.set_sha256("digest"); message.set_matched_rows(0);
    const auto decoded = codec::from_wire(message); EXPECT_EQ(decoded.query, "query"); EXPECT_EQ(decoded.stage, 7u); EXPECT_EQ(decoded.task, 8u); EXPECT_EQ(decoded.attempt, 9u); EXPECT_EQ(decoded.path, "/file"); EXPECT_EQ(decoded.rows, value.rows); EXPECT_EQ(decoded.bytes, value.bytes); EXPECT_EQ(decoded.sha256, "digest"); EXPECT_EQ(decoded.matched_rows, 0u);
    EXPECT_FALSE(codec::from_wire(wire::MetadataFile{}).matched_rows);
}
TEST(MetadataWire, PositionDeleteReferencesNormalizeCopiesAndRejectMatchCountEvenZero) {
    MetadataFile value; value.position_delete = MetadataPositionDeleteFile{{"/z", "/a"}};
    const auto encoded = codec::to_wire(value); ASSERT_TRUE(encoded.has_position_delete());
    ASSERT_EQ(encoded.position_delete().referenced_data_files_size(), 2); EXPECT_EQ(encoded.position_delete().referenced_data_files(0), "/a"); EXPECT_EQ(encoded.position_delete().referenced_data_files(1), "/z");
    EXPECT_EQ(value.position_delete->referenced_data_files, (std::vector<std::string>{"/z", "/a"}));
    wire::MetadataFile message; message.mutable_position_delete()->add_referenced_data_files("/z"); message.mutable_position_delete()->add_referenced_data_files("/a");
    const auto decoded = codec::from_wire(message); ASSERT_TRUE(decoded.position_delete); EXPECT_EQ(decoded.position_delete->referenced_data_files, (std::vector<std::string>{"/a", "/z"}));
    value.matched_rows = 0; validation([&] { codec::to_wire(value); });
    message.set_matched_rows(0); validation([&] { codec::from_wire(message); });
    message.clear_matched_rows(); message.mutable_position_delete()->add_referenced_data_files("/a"); validation([&] { codec::from_wire(message); });
    wire::MetadataFile empty; empty.mutable_position_delete(); validation([&] { codec::from_wire(empty); });
}
TEST(MetadataWire, AppendUsesOrdinarySchemaCoordinateAndPreservesFlags) {
    auto value = write(); value.pg_receipt = true;
    const auto encoded = codec::to_wire(value);
    EXPECT_EQ(encoded.schema_id(), 7); EXPECT_TRUE(encoded.pg_receipt()); EXPECT_FALSE(encoded.overwrite());
    EXPECT_FALSE(encoded.has_partition_overwrite()); EXPECT_FALSE(encoded.has_row_delta()); EXPECT_FALSE(encoded.has_cow_delete()); EXPECT_EQ(encoded.rewrite_files_size(), 0);
    auto input = wire_write(); input.set_pg_receipt(true); const auto decoded = codec::from_wire(input);
    expect_write(decoded); EXPECT_TRUE(decoded.pg_receipt); EXPECT_FALSE(decoded.overwrite); EXPECT_FALSE(decoded.row_delta); EXPECT_FALSE(decoded.cow_delete);
}
TEST(MetadataWire, SinglePartitionZeroIsPresentAndCarriesLegacyServiceFence) {
    auto value = write(); value.overwrite = true; value.overwrite_partition = 0;
    const auto encoded = codec::to_wire(value);
    EXPECT_EQ(encoded.schema_id(), -1); ASSERT_TRUE(encoded.has_partition_overwrite()); EXPECT_TRUE(encoded.partition_overwrite().has_value()); EXPECT_EQ(encoded.partition_overwrite().value(), 0); EXPECT_EQ(encoded.partition_overwrite().schema_id(), 7);
    auto input = wire_write(); input.set_schema_id(-1); input.set_overwrite(true); input.mutable_partition_overwrite()->set_schema_id(7); input.mutable_partition_overwrite()->set_value(0);
    const auto decoded = codec::from_wire(input); expect_write(decoded); EXPECT_EQ(decoded.overwrite_partition, 0); EXPECT_TRUE(decoded.overwrite);
    input.mutable_partition_overwrite()->clear_value(); validation([&] { codec::from_wire(input); });
    input.mutable_partition_overwrite()->set_value(0); input.set_schema_id(7); validation([&] { codec::from_wire(input); });
}
TEST(MetadataWire, PartitionSetsNormalizeCopiesAndRejectMixedOrDuplicateScopes) {
    auto value = write(); value.overwrite = true; value.overwrite_partitions = std::vector<int64_t>{9, -2, 0};
    const auto encoded = codec::to_wire(value); EXPECT_EQ(encoded.schema_id(), -1); EXPECT_EQ(encoded.partition_set_overwrite().schema_id(), 7);
    ASSERT_EQ(encoded.partition_set_overwrite().values_size(), 3);
    EXPECT_EQ(encoded.partition_set_overwrite().values(0), -2); EXPECT_EQ(encoded.partition_set_overwrite().values(1), 0); EXPECT_EQ(encoded.partition_set_overwrite().values(2), 9);
    EXPECT_EQ(*value.overwrite_partitions, (std::vector<int64_t>{9, -2, 0}));
    auto input = wire_write(); input.set_schema_id(-1); input.set_overwrite(true); input.mutable_partition_set_overwrite()->set_schema_id(7); input.mutable_partition_set_overwrite()->add_values(9); input.mutable_partition_set_overwrite()->add_values(-2); input.mutable_partition_set_overwrite()->add_values(0);
    const auto decoded = codec::from_wire(input); expect_write(decoded); ASSERT_TRUE(decoded.overwrite_partitions);
    EXPECT_EQ(*decoded.overwrite_partitions, (std::vector<int64_t>{-2, 0, 9}));
    input.mutable_partition_overwrite()->set_value(1); validation([&] { codec::from_wire(input); });
    value.overwrite_partition = 1; validation([&] { codec::to_wire(value); });
    value.overwrite_partition.reset(); value.overwrite_partitions = std::vector<int64_t>{0, 0}; validation([&] { codec::to_wire(value); });
}
TEST(MetadataWire, TypedPartitionKeysKeepNullEmptyAndBinaryDistinct) {
    auto value = write(); value.overwrite = true;
    const std::string binary("\0\xff", 2);
    value.overwrite_values = MetadataPartitionValues{9, {binary, std::string{}, std::nullopt}};
    const auto encoded = codec::to_wire(value); EXPECT_EQ(encoded.schema_id(), -1);
    const auto &scope = encoded.partition_values_overwrite(); EXPECT_EQ(scope.schema_id(), 7); EXPECT_EQ(scope.source_id(), 9u); ASSERT_EQ(scope.values_size(), 3);
    EXPECT_FALSE(scope.values(0).has_value()); EXPECT_TRUE(scope.values(1).has_value()); EXPECT_TRUE(scope.values(1).value().empty()); EXPECT_EQ(scope.values(2).value(), binary);
    EXPECT_EQ(value.overwrite_values->values[0], binary);
    auto input = wire_write(); input.set_schema_id(-1); input.set_overwrite(true); auto *partition = input.mutable_partition_values_overwrite(); partition->set_schema_id(7); partition->set_source_id(9); partition->add_values()->set_value(binary); partition->add_values(); partition->add_values()->set_value("");
    const auto decoded = codec::from_wire(input); expect_write(decoded); ASSERT_TRUE(decoded.overwrite_values); EXPECT_EQ(decoded.overwrite_values->source_id, 9u); EXPECT_EQ(decoded.overwrite_values->values, (std::vector<std::optional<std::string>>{std::nullopt, std::string{}, binary}));
    input.set_overwrite(false); validation([&] { codec::from_wire(input); });
    value.overwrite_partition = 0; validation([&] { codec::to_wire(value); });
}
TEST(MetadataWire, CowDeleteAndUpdateRestoreSchemaFromDedicatedEnvelope) {
    for (bool update : {false, true}) {
        auto value = write(); value.cow_delete = MetadataIntegerEquality{9, -42}; value.cow_update = update;
        const auto encoded = codec::to_wire(value); EXPECT_EQ(encoded.schema_id(), -1); EXPECT_EQ(encoded.cow_delete_schema_id(), 7); EXPECT_EQ(encoded.cow_delete().field_id(), 9u); EXPECT_EQ(encoded.cow_delete().value(), -42); EXPECT_EQ(encoded.cow_update(), update);
        auto input = wire_write(); input.set_schema_id(-1); input.set_cow_delete_schema_id(7); input.mutable_cow_delete()->set_field_id(9); input.mutable_cow_delete()->set_value(-42); input.set_cow_update(update);
        const auto decoded = codec::from_wire(input); expect_write(decoded); ASSERT_TRUE(decoded.cow_delete); EXPECT_EQ(decoded.cow_delete->field_id, 9u); EXPECT_EQ(decoded.cow_delete->value, -42); EXPECT_EQ(decoded.cow_update, update);
        input.set_overwrite(true); validation([&] { codec::from_wire(input); });
    }
    auto missing = wire_write(); missing.set_cow_update(true); validation([&] { codec::from_wire(missing); });
}
TEST(MetadataWire, RewriteRestoresDedicatedSchemaSortsIncomingFilesAndRequiresLegalEnvelope) {
    auto value = write(); value.rewrite_files = {"/z", "/a"};
    const auto encoded = codec::to_wire(value); EXPECT_EQ(encoded.schema_id(), -1); EXPECT_EQ(encoded.rewrite_schema_id(), 7);
    ASSERT_EQ(encoded.rewrite_files_size(), 2);
    EXPECT_EQ(encoded.rewrite_files(0), "/z"); EXPECT_EQ(encoded.rewrite_files(1), "/a");
    auto input = wire_write(); input.set_schema_id(-1); input.set_rewrite_schema_id(7); input.add_rewrite_files("/z"); input.add_rewrite_files("/a");
    const auto decoded = codec::from_wire(input); expect_write(decoded); EXPECT_EQ(decoded.rewrite_files, (std::vector<std::string>{"/a", "/z"}));
    input.set_pg_receipt(true); validation([&] { codec::from_wire(input); }); input.set_pg_receipt(false);
    input.set_schema_id(7); validation([&] { codec::from_wire(input); }); input.set_schema_id(-1);
    input.set_rewrite_files(1, "/z"); validation([&] { codec::from_wire(input); });
    input.clear_rewrite_files(); input.add_rewrite_files("/a"); validation([&] { codec::from_wire(input); });
}
TEST(MetadataWire, PartitionRewriteZeroNeedsBothSchemaFencesAndExplicitValue) {
    auto value = write(); value.rewrite_files = {"/a", "/b"}; value.rewrite_partition = 0;
    const auto encoded = codec::to_wire(value); EXPECT_EQ(encoded.schema_id(), -1); EXPECT_EQ(encoded.rewrite_schema_id(), -1); ASSERT_TRUE(encoded.rewrite_partition().has_value()); EXPECT_EQ(encoded.rewrite_partition().value(), 0); EXPECT_EQ(encoded.rewrite_partition().schema_id(), 7);
    auto input = wire_write(); input.set_schema_id(-1); input.set_rewrite_schema_id(-1); input.add_rewrite_files("/a"); input.add_rewrite_files("/b"); input.mutable_rewrite_partition()->set_value(0); input.mutable_rewrite_partition()->set_schema_id(7);
    const auto decoded = codec::from_wire(input); expect_write(decoded); EXPECT_EQ(decoded.rewrite_partition, 0);
    input.mutable_rewrite_partition()->clear_value(); validation([&] { codec::from_wire(input); });
    input.mutable_rewrite_partition()->set_value(0); input.set_rewrite_schema_id(7); validation([&] { codec::from_wire(input); });
}
TEST(MetadataWire, RowDeltaAllCommandsCarryExplicitZeroSnapshotAndDedicatedSchema) {
    const std::vector<std::pair<IcebergRowWriteCommand, wire::MetadataRowDelta::Command>> commands{
        {IcebergRowWriteCommand::Delete, wire::MetadataRowDelta::DELETE}, {IcebergRowWriteCommand::Update, wire::MetadataRowDelta::UPDATE}, {IcebergRowWriteCommand::Merge, wire::MetadataRowDelta::MERGE}};
    for (auto entry : commands) {
        auto value = write(); value.row_delta = MetadataRowDelta{entry.first, 0};
        const auto encoded = codec::to_wire(value); EXPECT_EQ(encoded.schema_id(), -1); ASSERT_TRUE(encoded.has_row_delta());
        EXPECT_EQ(encoded.row_delta().command(), entry.second); EXPECT_TRUE(encoded.row_delta().has_base_snapshot()); EXPECT_EQ(encoded.row_delta().base_snapshot(), 0); EXPECT_TRUE(encoded.row_delta().has_schema_id()); EXPECT_EQ(encoded.row_delta().schema_id(), 7);
        auto input = wire_write(); input.set_schema_id(-1); input.mutable_row_delta()->set_command(entry.second); input.mutable_row_delta()->set_base_snapshot(0); input.mutable_row_delta()->set_schema_id(7);
        const auto decoded = codec::from_wire(input); expect_write(decoded); ASSERT_TRUE(decoded.row_delta); EXPECT_EQ(decoded.row_delta->command, entry.first); EXPECT_EQ(decoded.row_delta->base_snapshot, 0);
    }
}
TEST(MetadataWire, RowDeltaRejectsMissingCoordinatesUnknownCommandsAndMixedModes) {
    auto input = wire_write(); input.set_schema_id(-1); auto *delta = input.mutable_row_delta(); delta->set_command(wire::MetadataRowDelta::DELETE);
    validation([&] { codec::from_wire(input); }); delta->set_base_snapshot(0); validation([&] { codec::from_wire(input); }); delta->set_schema_id(7);
    delta->set_command(static_cast<wire::MetadataRowDelta::Command>(99)); validation([&] { codec::from_wire(input); }); delta->set_command(wire::MetadataRowDelta::DELETE);
    input.set_schema_id(7); validation([&] { codec::from_wire(input); }); input.set_schema_id(-1);
    input.set_overwrite(true); validation([&] { codec::from_wire(input); });
    auto value = write(); value.row_delta = MetadataRowDelta{IcebergRowWriteCommand::Delete, 0}; value.rewrite_files = {"/a", "/b"}; validation([&] { codec::to_wire(value); });
}
} // namespace
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
