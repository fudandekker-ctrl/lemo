#include "gtest_runner.hpp"
#include "lemo/catalog/internal_metadata.hpp"
#include <iostream>
#include <stdexcept>
#include <type_traits>
namespace lemo { class CatalogClient; class CatalogStore; class CatalogRpcService; class DuckDBExecutor; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::CatalogClient>::value && !Complete<lemo::CatalogStore>::value &&
    !Complete<lemo::CatalogRpcService>::value && !Complete<lemo::DuckDBExecutor>::value,
    "internal metadata codecs must not expose RPC/store/engine implementations");
namespace {
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
}
static int run_contract_scenario() {
    try {
        // Frozen v2 text, independent of the encoder's output. No files or DB.
        const std::string snapshot = "LEMO_INTERNAL_TABLE 2\n\"table-id\" \"orders\" \"op\" \"\" 1\n1\n1 \"id\" 0 0 0 0\n0\n";
        const auto value = lemo::decode_internal_snapshot(snapshot);
        check(value.table_id == "table-id" && value.name == "orders" && value.revision == 1 &&
            value.schema.size() == 1 && value.schema[0].type.kind == lemo::TypeKind::BigInt &&
            !value.schema[0].nullable && value.manifests.empty(), "v2 snapshot value changed");
        check(lemo::encode_internal_snapshot(value) == snapshot, "v2 snapshot bytes changed");
        const std::string manifest = "LEMO_INTERNAL_MANIFEST 1\n\"table-id\"\n1\n\"parquet\" \"/data/part.parquet\" 3 7 \"" + std::string(64, 'a') + "\"\n";
        const auto files = lemo::decode_internal_manifest(manifest);
        check(files.files.size() == 1 && files.files[0].rows == 3 &&
            files.files[0].fingerprint.bytes == 7, "manifest metadata changed");
        check(lemo::encode_internal_manifest(files) == manifest, "manifest bytes changed");
        const auto ref = lemo::describe_internal_manifest("/data/manifest", files);
        check(ref.files == 1 && ref.rows == 3 && ref.data_bytes == 7 &&
            ref.fingerprint.bytes == manifest.size(), "manifest description changed");
        bool rejected = false;
        try { lemo::decode_internal_manifest(manifest + "trailing"); }
        catch (const std::invalid_argument &) { rejected = true; }
        check(rejected, "trailing manifest data must still be rejected");
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}

TEST(ModuleContracts, internal_metadata_contracts) {
    ASSERT_EQ(run_contract_scenario(), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
