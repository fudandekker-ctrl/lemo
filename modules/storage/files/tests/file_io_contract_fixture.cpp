#include "gtest_runner.hpp"
#include "lemo/storage/file_io.hpp"
#include <fstream>
#include <cstdlib>
#include <type_traits>
#include <unistd.h>
namespace lemo { class DuckDBExecutor; class DuckDBFileIO; class S3FileIO; class HdfsFileIO; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
template<class T, class = void> struct ConfiguresEngine : std::false_type {};
template<class T> struct ConfiguresEngine<T, std::void_t<decltype(&T::configure)>> : std::true_type {};
static_assert(!Complete<lemo::DuckDBExecutor>::value && !Complete<lemo::DuckDBFileIO>::value &&
    !Complete<lemo::S3FileIO>::value && !Complete<lemo::HdfsFileIO>::value,
    "file contracts cannot import native scan implementations");
static_assert(!ConfiguresEngine<lemo::FileIO>::value && !ConfiguresEngine<lemo::LocalFileIO>::value,
    "metadata-only file IO cannot require engine setup");
static int run_contract_scenario() {
    namespace fs = std::filesystem;
    auto pattern = (fs::temp_directory_path() / "lemo-file-contract-XXXXXX").string();
    if (!mkdtemp(pattern.data())) return 1;
    struct Cleanup {
        fs::path path;
        ~Cleanup() { std::error_code error; fs::remove_all(path, error); }
    } cleanup{pattern};
    const auto file = cleanup.path / "metadata.json";
    { std::ofstream out(file, std::ios::binary); out << "{\"snapshot\":7}"; }
    lemo::LocalFileIO io;
    const lemo::FileIO &files = io;
    if (files.read_metadata(file.string()) != "{\"snapshot\":7}" ||
            files.canonical_uri("file://" + file.string()) != file.string() ||
            files.scan_location(file.string()) != file.string()) return 2;
    bool rejected = false;
    try { files.canonical_uri("relative/metadata.json"); } catch (const std::runtime_error &) { rejected = true; }
    if (!rejected) return 3;
    fs::resize_file(file, 0);
    rejected = false;
    try { files.read_metadata(file.string()); }
    catch (const std::runtime_error &error) {
        rejected = std::string(error.what()) == "scan planner: empty metadata file";
    }
    if (!rejected) return 4;

    constexpr std::size_t maximum_metadata_bytes = 8 * 1024 * 1024;
    fs::resize_file(file, maximum_metadata_bytes);
    if (files.read_metadata(file.string()) != std::string(maximum_metadata_bytes, '\0')) return 5;
    fs::resize_file(file, maximum_metadata_bytes + 1);
    rejected = false;
    try { files.read_metadata(file.string()); } catch (const lemo::IcebergManifestScanLimit &) { rejected = true; }
    return rejected ? 0 : 6;
}

TEST(ModuleContracts, file_io_contracts) {
    ASSERT_EQ(run_contract_scenario(), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
