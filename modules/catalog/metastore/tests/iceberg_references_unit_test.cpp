#include "catalog_sqlite_fixture.hpp"
#include "lemo/catalog/iceberg_references.hpp"
#include "lemo/storage/file_io_engine.hpp"
#include <fstream>
#include <map>
#include <algorithm>
namespace {
using namespace lemo;
namespace fs = std::filesystem;
fs::path extension_directory;
// Tiny independent Avro OCF fixtures, using the null codec and primitive fields.
// Source: Avro 1.12 specification, Binary Encoding / Object Container Files.
std::string avro_long(uint64_t value) {
    value <<= 1; std::string bytes;
    do { auto byte = static_cast<unsigned char>(value & 127); value >>= 7; if (value) byte |= 128; bytes.push_back(static_cast<char>(byte)); } while (value);
    return bytes;
}
std::string avro_string(const std::string &value) { return avro_long(value.size()) + value; }
void avro_file(const fs::path &path, const std::string &schema, const std::vector<std::string> &records) {
    const std::string sync = "0123456789abcdef";
    std::string header("Obj\x01", 4); header += avro_long(2) + avro_string("avro.schema") + avro_string(schema) + avro_string("avro.codec") + avro_string("null") + avro_long(0) + sync;
    std::string data; for (const auto &record : records) data += record;
    std::ofstream(path, std::ios::binary) << header << avro_long(records.size()) << avro_long(data.size()) << data << sync;
}
class ControlledIO final : public DuckDBFileIO {
public:
    std::map<std::string, std::string> metadata;
    std::map<std::string, std::string> aliases;
    mutable std::vector<std::string> reads, scans;
    mutable int configurations = 0;
    std::exception_ptr error;
    std::string read_metadata(const std::string &uri) const override { reads.push_back(uri); if (error) std::rethrow_exception(error); return metadata.at(uri); }
    std::string canonical_uri(const std::string &uri) const override { auto found = aliases.find(uri); return found == aliases.end() ? uri : found->second; }
    std::string scan_location(const std::string &uri) const override { scans.push_back(uri); return uri; }
    void configure(DuckDBExecutor &) const override { ++configurations; }
};
class IcebergReferencesUnit : public lemo::test::CatalogSqliteFixture {
protected:
    ControlledIO io;
    const std::string head = "/metadata/head", child = "/metadata/child";
    std::vector<std::string> collect() { return collect_iceberg_references(head, "table-id", extension_directory, io); }
};
TEST_F(IcebergReferencesUnit, MetadataOnlyClosureKeepsStatisticsCyclesAndCanonicalDeduplication) {
    io.metadata[head] = R"({"format-version":2,"table-uuid":"table-id","snapshots":[],"metadata-log":[{"metadata-file":"/metadata/child"},{"metadata-file":"/metadata/child"}],"statistics":[{"statistics-path":"/statistics/a"}],"partition-statistics":[{"statistics-path":"/statistics/alias"}]})";
    io.aliases["/statistics/alias"] = "/statistics/a";
    io.metadata[child] = R"({"format-version":2,"table-uuid":"table-id","snapshots":[],"metadata-log":[{"metadata-file":"/metadata/head"}]})";
    EXPECT_EQ(collect(), (std::vector<std::string>{child, head, "/statistics/a"})); EXPECT_EQ(io.reads, (std::vector<std::string>{head, child})); EXPECT_TRUE(io.scans.empty()); EXPECT_EQ(io.configurations, 1);
}
TEST_F(IcebergReferencesUnit, AvroClosureKeepsLiveDeletedAndSharedEntriesWithoutOpeningDataFiles) {
    const auto list = root / "l'ist.avro", manifest = root / "manifest.avro";
    const std::string list_schema = R"({"type":"record","name":"manifest_list","fields":[{"name":"manifest_path","type":"string"}]})";
    const std::string manifest_schema = R"({"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int"},{"name":"data_file","type":{"type":"record","name":"data_record","fields":[{"name":"file_path","type":"string"}]}}]})";
    avro_file(list, list_schema, {avro_string(manifest.string()), avro_string(manifest.string())});
    avro_file(manifest, manifest_schema, {avro_long(0) + avro_string("/data/live"), avro_long(2) + avro_string("/data/deleted"), avro_long(1) + avro_string("/data/live")});
    io.metadata[head] = "{\"format-version\":2,\"table-uuid\":\"table-id\",\"snapshots\":[{\"snapshot-id\":1,\"manifest-list\":\"" + list.string() + "\"},{\"snapshot-id\":2,\"manifest-list\":\"" + list.string() + "\"}]}";
    auto expected = std::vector<std::string>{head, list.string(), manifest.string(), "/data/live", "/data/deleted"}; std::sort(expected.begin(), expected.end());
    EXPECT_EQ(collect(), expected); EXPECT_EQ(io.scans, (std::vector<std::string>{list.string(), manifest.string()})); EXPECT_EQ(io.reads, (std::vector<std::string>{head}));
}
TEST_F(IcebergReferencesUnit, InvalidFormatIdentityDuplicateKeysAndDanglingRefsFailClosed) {
    for (const auto &document : {
            R"({"format-version":1,"table-uuid":"table-id"})",
            R"({"format-version":2,"table-uuid":"other"})",
            R"({"format-version":2,"format-version":2,"table-uuid":"table-id"})",
            R"({"format-version":2,"table-uuid":"table-id","refs":{"main":{"snapshot-id":9}},"snapshots":[]})",
            R"({"format-version":2,"table-uuid":"table-id","snapshots":{}})",
            "not json"}) {
        SCOPED_TRACE(document); io.metadata[head] = document; EXPECT_THROW(collect(), std::exception);
    }
    io.metadata[head] = R"({"format-version":2,"table-uuid":"table-id","snapshots":[]})";
    EXPECT_EQ(collect(), (std::vector<std::string>{head}));
}
TEST_F(IcebergReferencesUnit, MetadataFailurePropagatesWithoutReturningPartialClosure) {
    io.metadata[head] = R"({"format-version":2,"table-uuid":"table-id","metadata-log":[{"metadata-file":"/metadata/child"}]})";
    io.error = std::make_exception_ptr(std::logic_error("metadata unavailable"));
    EXPECT_THROW(collect(), std::logic_error); EXPECT_EQ(io.reads, (std::vector<std::string>{head})); EXPECT_TRUE(io.scans.empty());
}
TEST_F(IcebergReferencesUnit, ReferenceCountAndUriLengthLimitsRejectInsteadOfTruncating) {
    std::string many = R"({"format-version":2,"table-uuid":"table-id","statistics":[)";
    for (int i = 0; i < 10000; ++i) { if (i) many += ','; many += "{\"statistics-path\":\"/statistics/" + std::to_string(i) + "\"}"; }
    io.metadata[head] = many + "]}"; EXPECT_THROW(collect(), std::runtime_error); // metadata root makes 10001 references.
    io.metadata[head] = "{\"format-version\":2,\"table-uuid\":\"table-id\",\"statistics\":[{\"statistics-path\":\"/" + std::string(16384, 'x') + "\"}]}";
    EXPECT_THROW(collect(), std::runtime_error);
}
TEST_F(IcebergReferencesUnit, CorruptManifestFailsAndNeverSubstitutesAnEmptySet) {
    const auto list = root / "broken.avro"; std::ofstream(list, std::ios::binary) << "not avro";
    io.metadata[head] = "{\"format-version\":2,\"table-uuid\":\"table-id\",\"snapshots\":[{\"manifest-list\":\"" + list.string() + "\"}]}";
    EXPECT_THROW(collect(), std::exception); EXPECT_EQ(io.scans, (std::vector<std::string>{list.string()}));
}
} // namespace
int main(int argc, char **argv) {
    if (argc < 2) return 2; extension_directory = argv[1];
    for (int i = 1; i + 1 < argc; ++i) argv[i] = argv[i + 1]; --argc; argv[argc] = nullptr;
    lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS();
}
