#include "catalog_sqlite_fixture.hpp"
#include "iceberg_memory_io.hpp"
#include "../src/iceberg/provider.hpp"
#include "../src/iceberg/provider_description.hpp"
#include "../src/external_catalog.hpp"
#include <fstream>
#include <algorithm>
namespace {
using namespace lemo;
using namespace lemo::metadata;
namespace fs = std::filesystem;
const std::string uuid = "12345678-1234-1234-1234-123456789abc";
// Independent minimal Iceberg v2 metadata, no data/manifest files involved.
const std::string metadata = R"({"format-version":2,"table-uuid":"12345678-1234-1234-1234-123456789abc","location":"/tables/orders","last-sequence-number":0,"last-updated-ms":1234,"last-column-id":9,"current-schema-id":0,"schemas":[{"type":"struct","schema-id":0,"fields":[{"id":9,"name":"id","required":true,"type":"long"}]}],"partition-specs":[{"spec-id":0,"fields":[]}],"default-spec-id":0,"last-partition-id":999,"properties":{},"current-snapshot-id":-1,"snapshots":[],"snapshot-log":[],"metadata-log":[],"sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,"refs":{}})";
template<class T> T take(iceberg::Result<T> value) { if (!value) throw std::runtime_error(value.error().message); return std::move(*value); }
void ok(iceberg::Status value) { if (!value) throw std::runtime_error(value.error().message); }
template<class Action> void error_code(MetadataErrorCode code, Action action) { try { action(); FAIL() << "expected metadata error"; } catch (const MetadataError &error) { EXPECT_EQ(error.code, code); } }
TEST(InternalProviderUnit, FixedDescriptionReadsOnlyCapturedMetadataAndKeepsSchemaLayoutIdentity) {
    auto io = std::make_shared<lemo::test::IcebergMemoryIO>(); io->state->files["/fixed/v1.metadata.json"] = metadata;
    provider_description_detail::Cache cache;
    InternalIcebergProvider::DescriptionRead captured{"catalog-id", {}, io, true};
    captured.description.table.table = {"local", "analytics", "orders"}; captured.description.table.table_id = "catalog-table-id";
    captured.description.table.metadata = "/fixed/v1.metadata.json"; captured.description.table.revision = 7;
    const auto result = provider_description_detail::read(captured, cache);
    EXPECT_EQ(result.table.table_id, "catalog-table-id"); EXPECT_EQ(result.table.revision, 7);
    EXPECT_EQ(result.source_identity, uuid); EXPECT_EQ(result.definition_version, "/fixed/v1.metadata.json");
    EXPECT_EQ(result.table.schema, (LogicalSchema{{9, "id", {LogicalTypeId::BigInt}, false}})); EXPECT_EQ(result.table.location, "/tables/orders");
    EXPECT_EQ(result.table.snapshot, 0); EXPECT_EQ(result.layout.default_spec_id, 0); ASSERT_EQ(result.layout.specs.size(), 1u);
    captured.schema = false; const auto layout = provider_description_detail::read(captured, cache); EXPECT_TRUE(layout.table.schema.empty()); EXPECT_EQ(layout.source_identity, uuid);
}
TEST(InternalProviderUnit, DescriptionPropagatesIoFailureAndCancellationWithoutOpeningAnotherMetadataUri) {
    auto io = std::make_shared<lemo::test::IcebergMemoryIO>(); io->state->files["/fixed/v1.metadata.json"] = metadata;
    provider_description_detail::Cache cache;
    InternalIcebergProvider::DescriptionRead captured{"catalog-id", {}, io, true}; captured.description.table.metadata = "/fixed/v1.metadata.json";
    ASSERT_EQ(provider_description_detail::read(captured, cache).source_identity, uuid);
    io->state->failures.insert("input"); error_code(MetadataErrorCode::IO, [&] { provider_description_detail::read(captured, cache); });
    io->state->failures.clear(); io->state->events.clear();
    EXPECT_THROW(provider_description_detail::read(captured, cache, [] { throw std::runtime_error("cancelled"); }), std::runtime_error); EXPECT_TRUE(io->state->events.empty());
    EXPECT_EQ(provider_description_detail::read(captured, cache).source_identity, uuid);
}
TEST(InternalProviderUnit, RepeatedDescriptionUsesCurrentIdentityAndRereadsExactBytes) {
    provider_description_detail::Cache cache;
    auto io = std::make_shared<lemo::test::IcebergMemoryIO>();
    InternalIcebergProvider::DescriptionRead captured{"catalog-id", {}, io, true};
    auto &table = captured.description.table;
    table.metadata = "/fixed/v1.metadata.json";
    io->state->files[table.metadata] = metadata;
    auto read = [&] { return provider_description_detail::read(captured, cache); };
    auto first = read();
    ASSERT_EQ(first.table.schema.size(), 1u);
    first.table.schema.front().name = "mutated";
    const auto entry = cache.find(metadata, true);
    ASSERT_TRUE(entry);
    table.table_id = "new-table";
    table.revision = 8;
    table.ownership = "managed";
    table.metadata = "/fixed/v2.metadata.json";
    io->state->files[table.metadata] = metadata;
    const auto again = read();
    EXPECT_EQ(cache.find(metadata, true), entry);
    EXPECT_EQ(again.table.table_id, table.table_id);
    EXPECT_EQ(again.table.revision, table.revision);
    EXPECT_EQ(again.table.ownership, table.ownership);
    EXPECT_EQ(again.definition_version, table.metadata);
    EXPECT_EQ(again.table.schema, (LogicalSchema{{9, "id", {LogicalTypeId::BigInt}, false}}));
    auto &events = io->state->events;
    EXPECT_EQ(std::count(events.begin(), events.end(), "read"), 2);

    // A second parse would return the original location. Seed a distinguishable
    // value to verify the hit path independently of duplicate suppression.
    provider_description_detail::Cache seeded;
    auto sentinel = std::make_shared<provider_description_detail::Entry>(*entry);
    sentinel->decoded.location = "/cached";
    seeded.insert(std::move(sentinel));
    EXPECT_EQ(provider_description_detail::read(captured, seeded).table.location, "/cached");
    EXPECT_EQ(std::count(events.begin(), events.end(), "read"), 3);
    captured.schema = false;
    EXPECT_EQ(provider_description_detail::read(captured, seeded).table.location, "/tables/orders");
    captured.schema = true;

    auto &file = io->state->files.at(table.metadata);
    file.replace(file.find("orders"), 6, "people");
    EXPECT_EQ(read().table.location, "/tables/people");
    file.front() = '!';
    error_code(MetadataErrorCode::Validation, read);
    EXPECT_FALSE(cache.find(file, true));
    io->state->files.erase(table.metadata);
    error_code(MetadataErrorCode::NotFound, read);
}
TEST(InternalProviderUnit, DescriptionCacheBoundsRetentionAndKeepsCodecValidation) {
    using provider_description_detail::Cache;
    Cache cache;
    auto io = std::make_shared<lemo::test::IcebergMemoryIO>();
    InternalIcebergProvider::DescriptionRead captured{"catalog-id", {}, io, true};
    auto &uri = captured.description.table.metadata;
    uri = "/fixed/v1.metadata.json";
    auto read = [&] { return provider_description_detail::read(captured, cache); };
    auto &file = io->state->files[uri];
    file = metadata;
    for (size_t i = 0; i <= Cache::capacity; ++i) {
        ASSERT_EQ(read().source_identity, uuid);
        ASSERT_TRUE(cache.find(file, true));
        file.push_back(' ');
    }
    EXPECT_FALSE(cache.find(metadata, true));
    file.resize(Cache::max_json_bytes + 1, ' ');
    EXPECT_EQ(read().source_identity, uuid);
    EXPECT_FALSE(cache.find(file, true));
    uri = "/fixed/v1.gz.metadata.json";
    io->state->files[uri] = metadata + " ";
    ASSERT_TRUE(cache.find(io->state->files[uri], true));
    EXPECT_THROW(read(), MetadataError);
    uri = "/fixed/invalid";
    io->state->events.clear();
    error_code(MetadataErrorCode::Validation, read);
    EXPECT_TRUE(io->state->events.empty());
}
TEST(InternalProviderUnit, PublicSchemaConversionPreservesIdNameNullabilityAndRejectsNestedTypes) {
    iceberg::Schema input({iceberg::SchemaField::MakeRequired(9, "id", std::make_shared<iceberg::LongType>()), iceberg::SchemaField::MakeOptional(2, "name", std::make_shared<iceberg::StringType>())});
    EXPECT_EQ(iceberg_schemas(input).logical, (LogicalSchema{{9, "id", {LogicalTypeId::BigInt}, false}, {2, "name", {LogicalTypeId::Varchar}, true}}));
    auto nested = std::make_shared<iceberg::StructType>(std::vector<iceberg::SchemaField>{iceberg::SchemaField::MakeOptional(3, "child", std::make_shared<iceberg::LongType>())});
    iceberg::Schema unsupported({iceberg::SchemaField::MakeOptional(1, "nested", nested)});
    error_code(MetadataErrorCode::Unsupported, [&] { iceberg_schemas(unsupported); });
}
TEST(InternalProviderUnit, FieldAnnotationsSelectLogicalDomainWithoutChangingStorage) {
    const iceberg::Schema input({
        {9, "microseconds", iceberg::int64(), true, "lemo.logical-type.v1:TIME"},
        {2, "clock", iceberg::time(), false, ""},
        {3, "quantity", iceberg::int32(), false, "lemo.logical-type.v1:TINYINT"},
        {4, "count", iceberg::int32(), true, "ordinary documentation"}});
    const auto result = iceberg_schemas(input);
    EXPECT_EQ(result.logical, (LogicalSchema{
        {9, "microseconds", {LogicalTypeId::Time}, true}, {2, "clock", {LogicalTypeId::Time}, false},
        {3, "quantity", {LogicalTypeId::TinyInt}, false}, {4, "count", {LogicalTypeId::Integer}, true}}));
    EXPECT_EQ(result.storage, (StorageSchema{
        {9, "microseconds", {StorageTypeId::BigInt}, true}, {2, "clock", {StorageTypeId::Time}, false},
        {3, "quantity", {StorageTypeId::Integer}, false}, {4, "count", {StorageTypeId::Integer}, true}}));
    for (const auto *doc : {"lemo.logical-type.v1:TIME", "lemo.logical-type.v2:TINYINT"}) {
        const iceberg::Schema invalid({{1, "value", iceberg::int32(), true, doc}});
        error_code(MetadataErrorCode::Validation, [&] { iceberg_schemas(invalid); });
    }
}
struct FakeInternal final : CatalogProvider {
    mutable std::string called;
    std::vector<MetadataCatalog> catalogs() const override { called = "catalogs"; return {{"internal-id", "local", "internal", "/local", 1, true}}; }
    MetadataCatalogDescription catalog(const std::string &) const override { called = "catalog"; return {{"internal-id", "local", "internal", "/local", 1, true}, "internal", {"read"}}; }
    std::vector<MetadataNamespace> namespaces(const std::string &) const override { called = "namespaces"; return {}; }
    MetadataNamespace database(const std::string &, const std::string &) const override { called = "database"; return {}; }
    std::vector<MetadataTable> tables(const std::string &, const std::string &) const override { called = "tables"; return {}; }
    bool exists(const MetadataTable &) const override { called = "exists"; return true; }
    MetadataTableDescription table(const MetadataTable &, const std::string &) const override { called = "table"; return {}; }
    MetadataTableDescription table_layout(const MetadataTable &, const std::string &) const override { called = "layout"; return {}; }
    void manage(const std::string &, const std::string &, const std::string &, const std::string &, const MetadataProperties &) override { called = "manage"; }
    void refresh(const std::string &) const override { called = "refresh"; }
};
class CatalogRouterUnit : public lemo::test::CatalogSqliteFixture {
protected:
    FakeInternal internal;
    std::unique_ptr<CatalogRouter> router;
    fs::path warehouse;
    void SetUp() override {
        CatalogSqliteFixture::SetUp();
        if (HasFatalFailure()) return; database = root / "catalog.db";
        sql("CREATE TABLE ice_catalogs(id TEXT,name TEXT); INSERT INTO ice_catalogs VALUES('internal-id','local'); CREATE TABLE ice_management(operation TEXT PRIMARY KEY,payload TEXT NOT NULL)");
        warehouse = root / "warehouse"; fs::create_directory(warehouse);
        router = std::make_unique<CatalogRouter>(internal, root, (root / "absent-bridge").string());
    }
    void TearDown() override { router.reset(); CatalogSqliteFixture::TearDown(); }
    void attach(const std::string &connector = "iceberg-hadoop-local") { router->attach("attach", "external", connector, warehouse.string()); }
    fs::path table_directory() { const auto path = warehouse / "analytics" / "orders"; fs::create_directories(path / "metadata"); return path; }
};
TEST_F(CatalogRouterUnit, InternalCallsDelegateWithoutMountingOrChangingCapabilities) {
    EXPECT_TRUE(router->exists({"local", "ns", "table"})); EXPECT_EQ(internal.called, "exists");
    router->namespaces("local"); EXPECT_EQ(internal.called, "namespaces"); router->database("local", "ns"); EXPECT_EQ(internal.called, "database"); router->tables("local", "ns"); EXPECT_EQ(internal.called, "tables");
    router->table({"local", "ns", "table"}); EXPECT_EQ(internal.called, "table"); router->table_layout({"local", "ns", "table"}, "/version"); EXPECT_EQ(internal.called, "layout"); router->refresh("local"); EXPECT_EQ(internal.called, "refresh");
    router->manage("op", "namespace-create", "local", "ns", {}); EXPECT_EQ(internal.called, "manage");
    const auto catalog = router->catalog("local"); ASSERT_FALSE(catalog.capabilities.empty());
    EXPECT_EQ(catalog.capabilities.front(), "read"); EXPECT_NE(std::find(catalog.capabilities.begin(), catalog.capabilities.end(), "catalog.attach.hudi-cow-local"), catalog.capabilities.end());
}
TEST_F(CatalogRouterUnit, MountAndDetachAreDurableIdempotentAndPayloadBound) {
    attach(); const auto id = router->catalog("external").catalog.id; EXPECT_FALSE(id.empty()); attach(); EXPECT_EQ(router->catalog("external").catalog.id, id);
    error_code(MetadataErrorCode::Conflict, [&] { router->attach("attach", "different", "iceberg-hadoop-local", warehouse.string()); });
    CatalogRouter reopened(internal, root, ""); EXPECT_TRUE(reopened.external("external")); EXPECT_EQ(reopened.catalog("external").catalog.id, id);
    reopened.detach("detach", "external"); reopened.detach("detach", "external"); EXPECT_FALSE(reopened.external("external")); EXPECT_EQ(reopened.catalogs().size(), 1u);
}
TEST_F(CatalogRouterUnit, PointLookupSeesOtherRouterChangesAndPropagatesRegistryErrors) {
    CatalogRouter writer(internal, root, "");
    EXPECT_FALSE(router->external("external"));
    writer.attach("first", "external", "iceberg-hadoop-local", warehouse.string());
    ASSERT_TRUE(router->external("external"));
    EXPECT_FALSE(router->external(std::string("external\0suffix", 15)));
    const auto first = router->catalog("external").catalog.id;
    writer.detach("remove", "external");
    EXPECT_FALSE(router->external("external"));
    writer.attach("second", "external", "iceberg-hadoop-local", warehouse.string());
    ASSERT_TRUE(router->external("external"));
    EXPECT_NE(router->catalog("external").catalog.id, first);
    sql("ALTER TABLE external_catalogs RENAME TO unavailable");
    error_code(MetadataErrorCode::IO, [&] { router->external("external"); });
    sql("ALTER TABLE unavailable RENAME TO external_catalogs");
    EXPECT_TRUE(router->external("external"));
}
TEST_F(CatalogRouterUnit, AttachRejectsInternalCollisionUnsupportedConnectorAndRelativeWarehouse) {
    error_code(MetadataErrorCode::Conflict, [&] { router->attach("op1", "local", "iceberg-hadoop-local", warehouse.string()); });
    error_code(MetadataErrorCode::Unsupported, [&] { router->attach("op2", "external", "rest", warehouse.string()); });
    error_code(MetadataErrorCode::Validation, [&] { router->attach("op3", "external", "iceberg-hadoop-local", "relative"); });
    error_code(MetadataErrorCode::Validation, [&] { router->attach("bad op", "external", "iceberg-hadoop-local", warehouse.string()); });
    EXPECT_FALSE(router->external("external")); attach(); EXPECT_TRUE(router->external("external"));
}
TEST_F(CatalogRouterUnit, DiscoveryUsesSortedValidDirectoriesAndRejectsSymlinkMetadata) {
    attach(); const auto dir = table_directory(); fs::create_directories(warehouse / "z"); fs::create_directories(warehouse / "a"); fs::create_directories(warehouse / "bad space"); fs::create_directory_symlink(warehouse / "a", warehouse / "alias");
    const auto namespaces = router->namespaces("external"); ASSERT_EQ(namespaces.size(), 3u); EXPECT_EQ(namespaces[0].name, "a"); EXPECT_EQ(namespaces[1].name, "analytics"); EXPECT_EQ(namespaces[2].name, "z");
    const auto tables = router->tables("external", "analytics"); ASSERT_EQ(tables.size(), 1u); EXPECT_EQ(tables[0].name, "orders"); EXPECT_TRUE(router->exists({"external", "analytics", "orders"})); EXPECT_FALSE(router->exists({"external", "analytics", "missing"}));
    fs::remove_all(dir / "metadata"); fs::create_directory_symlink(warehouse / "a", dir / "metadata"); error_code(MetadataErrorCode::Unsupported, [&] { router->exists({"external", "analytics", "orders"}); });
}
TEST_F(CatalogRouterUnit, HadoopMetadataFollowsSuccessorAndKeepsMountScopedIdentity) {
    attach(); const auto dir = table_directory(); std::ofstream(dir / "metadata" / "version-hint.text") << "1\n"; std::ofstream(dir / "metadata" / "v1.metadata.json") << metadata; std::ofstream(dir / "metadata" / "v2.metadata.json") << metadata;
    const MetadataTable table{"external", "analytics", "orders"}; const auto result = router->table(table);
    EXPECT_EQ(result.table.revision, 2); EXPECT_EQ(result.source_identity, uuid); EXPECT_EQ(result.definition_version, (dir / "metadata" / "v2.metadata.json").string()); EXPECT_EQ(result.table.schema, (LogicalSchema{{9, "id", {LogicalTypeId::BigInt}, false}})); EXPECT_EQ(result.table.table_id, router->catalog("external").catalog.id + ":" + uuid);
    error_code(MetadataErrorCode::Unsupported, [&] { router->table(table, "/historical"); });
    EXPECT_THROW(router->read_description(router->prepare_description(table, ""), [] { throw std::runtime_error("cancelled"); }), std::runtime_error);
}
TEST_F(CatalogRouterUnit, ExternalScanKeepsBoundVersionAndRejectsRemount) {
    attach();
    const auto dir = table_directory() / "metadata";
    std::ofstream(dir / "version-hint.text") << "1";
    std::ofstream(dir / "v1.metadata.json") << metadata;
    const MetadataTable table{"external", "analytics", "orders"};
    const auto bound = router->table(table).table;
    std::ofstream(dir / "v2.metadata.json") << metadata;
    ASSERT_EQ(router->table(table).table.revision, 2);
    EXPECT_EQ(router->table(table, bound.metadata).table.revision, 1);
    const auto scan = [&] {
        return router->plan_read(router->prepare_description(table, {}), bound.table_id, 1, "query", {});
    };
    const auto read = scan();
    EXPECT_EQ(read.metadata, bound.metadata);
    EXPECT_EQ(read.schema, bound.schema);
    EXPECT_EQ(read.snapshot, 0);
    EXPECT_EQ(read.selected_file_rows, 0u);
    EXPECT_TRUE(read.files.empty());
    router->detach("detach", "external");
    router->attach("new", "external", "iceberg-hadoop-local", warehouse.string());
    error_code(MetadataErrorCode::Conflict, scan);
}
TEST_F(CatalogRouterUnit, MalformedHintAndCompressedMetadataFailWithoutReturningEmptyDescription) {
    attach(); const auto dir = table_directory(); const MetadataTable table{"external", "analytics", "orders"};
    for (const auto &hint : {"0", "-1", "1000000001", "1 trailing"}) {
        std::ofstream(dir / "metadata" / "version-hint.text") << hint;
        error_code(MetadataErrorCode::IO, [&] { router->table(table); });
    }
    std::ofstream(dir / "metadata" / "version-hint.text") << "1\n"; std::ofstream(dir / "metadata" / "v1.gz.metadata.json") << "compressed";
    error_code(MetadataErrorCode::Unsupported, [&] { router->table(table); });
}
TEST_F(CatalogRouterUnit, PreparedExternalDescriptionKeepsOriginalMountAfterDetachAndReattach) {
    attach(); const auto dir = table_directory(); std::ofstream(dir / "metadata" / "version-hint.text") << "1\n"; std::ofstream(dir / "metadata" / "v1.metadata.json") << metadata;
    const MetadataTable table{"external", "analytics", "orders"}; const auto id = router->catalog("external").catalog.id;
    auto prepared = router->prepare_description(table, ""); router->detach("detach", "external");
    const auto result = router->read_description(std::move(prepared)); EXPECT_EQ(result.table.table_id, id + ":" + uuid);
    router->attach("reattach", "external", "iceberg-hadoop-local", warehouse.string()); EXPECT_NE(router->catalog("external").catalog.id, id);
}
TEST_F(CatalogRouterUnit, MissingHudiBridgeReportsUnsupportedRatherThanEmptySchema) {
    attach("hudi-cow-local"); fs::create_directories(warehouse / "analytics" / "orders" / ".hoodie");
    error_code(MetadataErrorCode::Unsupported, [&] { router->table({"external", "analytics", "orders"}); });
}
} // namespace
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
