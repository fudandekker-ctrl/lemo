#include "catalog_sqlite_fixture.hpp"
#include "warehouse_fixture.hpp"
#include "../../transaction/src/iceberg/validated_files_operations.hpp"
#include <iceberg/type.h>
#include <fstream>
namespace {
using namespace lemo;
using namespace lemo::metadata;
namespace fs = std::filesystem;
class LocalWarehouseUnit : public lemo::test::CatalogSqliteFixture {
protected:
    std::optional<std::string> previous;
    bool environment_changed = false;
    void SetUp() override {
        CatalogSqliteFixture::SetUp();
        if (HasFatalFailure()) return;
        if (const char *value = std::getenv("LEMO_METADATA_WAREHOUSE_URI")) previous = value;
        environment_changed = true;
        unsetenv("LEMO_METADATA_WAREHOUSE_URI");
    }
    void TearDown() override {
        if (environment_changed) {
            if (previous) setenv("LEMO_METADATA_WAREHOUSE_URI", previous->c_str(), 1);
            else unsetenv("LEMO_METADATA_WAREHOUSE_URI");
        }
        CatalogSqliteFixture::TearDown();
    }
};
TEST_F(LocalWarehouseUnit, CacheSweepProtectsOpenFilesAndBoundsCombinedIdleBytes) {
    using Clock = WarehouseCache::Clock;
    WarehouseCache cache(root);
    auto active = cache.pin(false, "active");
    auto old = cache.pin(true, "older");
    auto recent = cache.pin(false, "recent");
    const auto a = *active, b = *old, c = *recent;
    std::ofstream(a) << "open";
    std::ofstream(b) << "older";
    std::ofstream(c) << "recent";
    old.reset();
    recent.reset();
    cache.sweep(Clock::now(), 6);
    EXPECT_TRUE(fs::exists(a));
    EXPECT_FALSE(fs::exists(b));
    EXPECT_TRUE(fs::exists(c));
    const auto expiry = Clock::now() + std::chrono::minutes(11);
    cache.sweep(expiry);
    EXPECT_TRUE(fs::exists(a));
    EXPECT_FALSE(fs::exists(c));
    active.reset();
    cache.sweep(expiry);
    EXPECT_FALSE(fs::exists(a));
}
TEST_F(LocalWarehouseUnit, CacheRestartsRemoveOnlyGeneratedFilesAndRetryFailedCleanup) {
    fs::create_directory(root / "warehouse-cache");
    const auto legacy = root / "warehouse-cache" / std::string(64, 'a');
    std::ofstream(legacy) << "legacy";
    std::ofstream(root / "warehouse-cache" / "keep") << "user";
    const auto abandoned = root / "tmp" / "maintenance-cache" / (std::string(64, 'b') + ".download");
    fs::create_directories(abandoned.parent_path());
    std::ofstream(abandoned) << "partial";
    const auto draft = abandoned.parent_path() / ".lemo-publish-0-1234";
    std::ofstream(draft) << "staging";
    std::ofstream(legacy.string() + ".backup.download") << "keep";
    std::ofstream(legacy.string() + ".other.publish") << "keep";
    std::ofstream(draft.string() + "-1") << "keep";
    WarehouseCache cache(root);
    EXPECT_TRUE(fs::exists(legacy));
    EXPECT_FALSE(fs::exists(abandoned));
    EXPECT_FALSE(fs::exists(draft));
    EXPECT_TRUE(fs::exists(legacy.string() + ".backup.download"));
    EXPECT_TRUE(fs::exists(legacy.string() + ".other.publish"));
    EXPECT_TRUE(fs::exists(draft.string() + "-1"));
    EXPECT_TRUE(fs::exists(root / "warehouse-cache" / "keep"));
    const auto path = *cache.pin(false, "retry");
    std::ofstream(path) << "delete me";
    const fs::path blocked = path.string() + ".download";
    fs::create_directory(blocked);
    std::ofstream(blocked / "obstruction") << "busy";
    EXPECT_THROW(cache.sweep(WarehouseCache::Clock::now(), 0), std::system_error);
    EXPECT_TRUE(fs::exists(path));
    fs::remove_all(blocked);
    fs::create_symlink(root / "warehouse-cache" / "keep", blocked);
    EXPECT_THROW(cache.sweep(WarehouseCache::Clock::now(), 0), std::system_error);
    EXPECT_THROW(cache.pin(false, "retry"), std::system_error);
    EXPECT_TRUE(fs::is_symlink(blocked));
    fs::remove(blocked);
    cache.sweep(WarehouseCache::Clock::now(), 0);
    EXPECT_FALSE(fs::exists(path));
}
TEST_F(LocalWarehouseUnit, WarehouseRejectsMissingAndLocalConfiguration) {
    EXPECT_THROW(Warehouse(root, false), MetadataError);
    setenv("LEMO_METADATA_WAREHOUSE_URI", root.c_str(), 1);
    EXPECT_THROW(Warehouse(root, false), MetadataError);
    EXPECT_FALSE(fs::exists(root / "warehouse.txt"));
    setenv("LEMO_METADATA_WAREHOUSE_URI", "s3://bucket/warehouse", 1);
    Warehouse warehouse(root, false);
    EXPECT_TRUE(warehouse.remote());
    EXPECT_EQ(Warehouse(root, true).location(), warehouse.location());
    setenv("LEMO_METADATA_WAREHOUSE_URI", "s3://bucket/other", 1);
    EXPECT_THROW(Warehouse(root, true), MetadataError);
}
TEST_F(LocalWarehouseUnit, PathChecksRejectRelativeTraversalOutsideAndSymlinkEscapes) {
    WarehouseFixture warehouse(root); const auto local = root / "object";
    EXPECT_NO_THROW(warehouse.check(local.string()));
    EXPECT_THROW(warehouse.check("relative"), MetadataError);
    EXPECT_THROW(warehouse.check((root / ".." / "escape").string()), MetadataError);
    EXPECT_THROW(warehouse.check((root.parent_path() / "outside-object").string()), MetadataError);
    fs::create_directory_symlink(root.parent_path(), root / "alias"); EXPECT_THROW(warehouse.check((root / "alias" / "outside-object").string()), MetadataError);
    std::ofstream(root / "warehouse.txt") << "test";
    fs::create_symlink(root / "warehouse.txt", root / "symlink"); EXPECT_THROW(warehouse.check((root / "symlink").string()), MetadataError);
}
TEST_F(LocalWarehouseUnit, PublicationIsImmutableAndIndependentReadersUseSameOwnedLocation) {
    WarehouseFixture warehouse(root); const auto object = (root / "object").string();
    EXPECT_FALSE(warehouse.exists(object)); warehouse.publish_bytes(object, "payload"); EXPECT_TRUE(warehouse.exists(object));
    EXPECT_EQ(warehouse.size(object), 7u); EXPECT_EQ(*warehouse.read(object), object); EXPECT_EQ(*warehouse.stage(object), object); EXPECT_THROW(warehouse.closed(object), MetadataError);
    const auto fingerprint = warehouse.fingerprint(object, 7); EXPECT_EQ(fingerprint.bytes, 7u); EXPECT_EQ(fingerprint.sha256, "239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5");
    EXPECT_THROW(warehouse.publish_bytes(object, "replacement"), std::exception);
    const auto reader = warehouse.independent_reader(); EXPECT_FALSE(reader->remote()); EXPECT_EQ(reader->location(), root.string()); EXPECT_EQ(reader->size(object), 7u);
    warehouse.remove(object); EXPECT_FALSE(reader->exists(object)); EXPECT_THROW(warehouse.remove(object), MetadataError);
}
TEST_F(LocalWarehouseUnit, CopyPublicationPreservesSourceAndRemoteOnlyOperationsRejectLocally) {
    WarehouseFixture warehouse(root); const auto source = root / "source", output = root / "copy"; std::ofstream(source) << "payload";
    warehouse.publish(output.string(), source); EXPECT_TRUE(fs::exists(source)); EXPECT_EQ(warehouse.size(output.string()), 7u);
    EXPECT_THROW(warehouse.range(output.string(), 0, 1), MetadataError);
    EXPECT_THROW(warehouse.inspect(output.string()), MetadataError);
    EXPECT_THROW(warehouse.gc_namespace(), MetadataError);
    EXPECT_THROW(warehouse.require_gc_namespace(std::string(64, 'a')), MetadataError);
    EXPECT_THROW(warehouse.remove_closed_upload_inode(output.string(), "17"), MetadataError);
    EXPECT_NO_THROW(warehouse.cleanup_lease_probe());
}
struct FakeValidationWarehouse {
    bool remote_value = true;
    std::string token = "stable-token";
    mutable std::vector<std::string> inspected;
    bool remote() const { return remote_value; }
    std::string identity(const std::string &uri) const { inspected.push_back(uri); return token; }
};
// The cache owns bindings/fingerprints, not Avro. A local descriptor codec keeps
// these UT independent of the external writer and never opens selected data URIs.
struct FakeManifestCodec {
    inline static std::vector<std::shared_ptr<iceberg::DataFile>> saved;
    static void write(const fs::path &path, const std::vector<std::shared_ptr<iceberg::DataFile>> &files,
        std::shared_ptr<iceberg::Schema>, const std::shared_ptr<iceberg::PartitionSpec> &) {
        saved = files; std::ofstream output(path, std::ios::binary); output << "unit-descriptor-artifact";
        output.close(); if (!output) throw std::runtime_error("fixture artifact write failed");
    }
    static std::vector<iceberg::ManifestEntry> read(const fs::path &, uint64_t,
        std::shared_ptr<iceberg::Schema>, const std::shared_ptr<iceberg::PartitionSpec> &) {
        std::vector<iceberg::ManifestEntry> entries;
        for (const auto &file : saved) { iceberg::ManifestEntry entry; entry.status = iceberg::ManifestStatus::kAdded;
            entry.data_file = std::make_shared<iceberg::DataFile>(*file); entries.push_back(std::move(entry)); }
        return entries;
    }
};
class ValidatedFilesUnit : public lemo::test::CatalogSqliteFixture {
protected:
    std::shared_ptr<FakeValidationWarehouse> warehouse = std::make_shared<FakeValidationWarehouse>();
    std::shared_ptr<iceberg::Schema> schema;
    std::shared_ptr<iceberg::PartitionSpec> spec = iceberg::PartitionSpec::Unpartitioned();
    MetadataWrite write;
    std::vector<MetadataFile> selected;
    ValidatedFileSet material;
    std::optional<std::string> previous;
    bool environment_changed = false;
    void SetUp() override {
        CatalogSqliteFixture::SetUp();
        if (HasFatalFailure()) return;
        FakeManifestCodec::saved.clear();
        if (const char *value = std::getenv("LEMO_METADATA_VALIDATION_REUSE_ENABLED")) previous = value;
        environment_changed = true;
        unsetenv("LEMO_METADATA_VALIDATION_REUSE_ENABLED");
        schema = std::make_shared<iceberg::Schema>(std::vector<iceberg::SchemaField>{iceberg::SchemaField::MakeRequired(9, "id", std::make_shared<iceberg::LongType>())});
        write.table = {"local", "analytics", "orders"}; write.operation = "operation"; write.query = "query"; write.table_id = "table-id"; write.base_metadata = "/metadata"; write.schema_id = 0; write.schema = {{9, "id", {LogicalTypeId::BigInt}, false}};
        MetadataFile input; input.query = "query"; input.path = "hdfs://warehouse/data.parquet"; input.rows = 3; input.bytes = 7; input.sha256.assign(64, 'a'); selected = {input};
        auto data = std::make_shared<iceberg::DataFile>(); data->content = iceberg::DataFile::Content::kData; data->file_format = iceberg::FileFormatType::kParquet; data->file_path = input.path; data->record_count = 3; data->file_size_in_bytes = 7; data->partition_spec_id = 0;
        material.files = {data}; material.identities = {"stable-token"};
    }
    void TearDown() override {
        FakeManifestCodec::saved.clear();
        if (environment_changed) {
            if (previous) setenv("LEMO_METADATA_VALIDATION_REUSE_ENABLED", previous->c_str(), 1);
            else unsetenv("LEMO_METADATA_VALIDATION_REUSE_ENABLED");
        }
        CatalogSqliteFixture::TearDown();
    }
    validation_files_detail::Operations<FakeValidationWarehouse, FakeManifestCodec> operations() { return {root, warehouse}; }
    void save() { operations().save(write, selected, material, schema, spec); }
    std::optional<ValidatedFileSet> load() { return operations().load(write, selected, schema, spec); }
    fs::path record() {
        for (const auto &file : fs::directory_iterator(root / "validated-writes")) if (file.path().extension() == ".txt") return file.path();
        throw std::runtime_error("fixture record missing");
    }
};
TEST_F(ValidatedFilesUnit, MissingOrDisabledReuseRemainsLegalWithoutInspectingObjects) {
    EXPECT_FALSE(load()); EXPECT_TRUE(warehouse->inspected.empty());
    setenv("LEMO_METADATA_VALIDATION_REUSE_ENABLED", "0", 1); save(); EXPECT_FALSE(fs::exists(root / "validated-writes")); EXPECT_FALSE(load());
    unsetenv("LEMO_METADATA_VALIDATION_REUSE_ENABLED"); warehouse->remote_value = false; save(); EXPECT_FALSE(load()); EXPECT_TRUE(warehouse->inspected.empty());
}
TEST_F(ValidatedFilesUnit, SavedArtifactReturnsDescriptorsOnlyAfterExactIdentityAndFingerprintVerification) {
    save(); const auto loaded = load(); ASSERT_TRUE(loaded); ASSERT_EQ(loaded->files.size(), 1u); EXPECT_EQ(loaded->identities, (std::vector<std::string>{"stable-token"}));
    ASSERT_TRUE(loaded->files[0]);
    EXPECT_EQ(loaded->files[0]->file_path, selected[0].path); EXPECT_EQ(loaded->files[0]->record_count, 3); EXPECT_EQ(loaded->files[0]->file_size_in_bytes, 7); EXPECT_EQ(loaded->files[0]->partition_spec_id, 0);
    EXPECT_EQ(warehouse->inspected, (std::vector<std::string>{selected[0].path})); EXPECT_NO_THROW(save());
    const auto original = FakeManifestCodec::saved;
    FakeManifestCodec::saved.clear(); EXPECT_THROW(load(), MetadataError);
    FakeManifestCodec::saved = original;
    auto changed = std::make_shared<iceberg::DataFile>(*original[0]); FakeManifestCodec::saved = {changed};
    changed->record_count = 4; EXPECT_THROW(load(), MetadataError); changed->record_count = 3;
    changed->file_path = "hdfs://warehouse/other.parquet"; EXPECT_THROW(load(), MetadataError); changed->file_path = selected[0].path;
    changed->content = iceberg::DataFile::Content::kPositionDeletes; EXPECT_THROW(load(), MetadataError);
    FakeManifestCodec::saved = original; EXPECT_TRUE(load());
}
TEST_F(ValidatedFilesUnit, RequestAndSelectedAttemptCoordinatesChooseIndependentCacheKeys) {
    save(); auto original = write; write.operation = "other-operation"; EXPECT_FALSE(load()); write = original;
    ++selected[0].attempt; EXPECT_FALSE(load()); --selected[0].attempt; EXPECT_TRUE(load());
    EXPECT_EQ(warehouse->inspected.size(), 1u);
}
TEST_F(ValidatedFilesUnit, ChangedRemoteIdentityAndManifestBytesFailWithoutReturningCachedData) {
    save(); warehouse->token = "changed"; EXPECT_THROW(load(), MetadataError); warehouse->token = "stable-token";
    for (const auto &file : fs::directory_iterator(root / "validated-writes")) if (file.path().extension() == ".avro") { fs::permissions(file.path(), fs::perms::owner_write, fs::perm_options::add); std::ofstream(file.path(), std::ios::binary | std::ios::app) << 'x'; }
    EXPECT_THROW(load(), MetadataError);
}
TEST_F(ValidatedFilesUnit, MalformedOrSymlinkRecordFailsClosedAndCanRecoverWithOriginalBytes) {
    save(); const auto path = record(); std::ifstream input(path); const std::string original((std::istreambuf_iterator<char>(input)), {});
    fs::permissions(path, fs::perms::owner_write, fs::perm_options::add);
    std::ofstream(path) << "LEMO_VALIDATED_FILES 2 corrupt"; EXPECT_THROW(load(), MetadataError);
    std::ofstream(path) << original << "trailing"; EXPECT_THROW(load(), MetadataError);
    std::ofstream(path) << original; EXPECT_TRUE(load());
    fs::rename(path, root / "outside-record"); fs::create_symlink(root / "outside-record", path); EXPECT_THROW(load(), MetadataError); EXPECT_TRUE(fs::exists(root / "outside-record"));
}
TEST_F(ValidatedFilesUnit, IncompleteSaveIsRejectedBeforePublishingArtifact) {
    material.identities.clear(); EXPECT_THROW(save(), MetadataError); EXPECT_FALSE(fs::exists(root / "validated-writes"));
    material.identities = {"stable-token"}; material.files.clear(); EXPECT_THROW(save(), MetadataError); EXPECT_FALSE(fs::exists(root / "validated-writes"));
}
TEST_F(ValidatedFilesUnit, CleanupDeletesOnlyExactRequestOwnedNamesAndLeavesForeignFiles) {
    save(); const auto directory = root / "validated-writes"; const auto digest = record().stem().string();
    const auto temporary = directory / (digest + "-12345678-1234-1234-1234-123456789abc.avro.tmp"); std::ofstream(temporary) << "incomplete";
    const auto foreign = directory / "foreign.avro", similar = directory / (digest + "-not-a-uuid.avro"); std::ofstream(foreign) << "foreign"; std::ofstream(similar) << "foreign";
    operations().remove(write, selected); EXPECT_FALSE(fs::exists(temporary)); EXPECT_TRUE(fs::exists(foreign)); EXPECT_TRUE(fs::exists(similar)); EXPECT_FALSE(load());
    EXPECT_NO_THROW(operations().remove(write, selected));
}
TEST_F(ValidatedFilesUnit, CleanupRejectsSymlinkOwnedNameWithoutDeletingItsTarget) {
    save(); const auto path = record(); fs::remove(path); const auto outside = root / "outside"; std::ofstream(outside) << "retain"; fs::create_symlink(outside, path);
    EXPECT_THROW(operations().remove(write, selected), MetadataError); EXPECT_TRUE(fs::exists(outside)); EXPECT_TRUE(fs::is_symlink(path));
}
} // namespace
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
