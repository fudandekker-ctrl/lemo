#include "gtest_runner.hpp"
#include "lemo/storage/file_io_engine.hpp"
#include "lemo/executor/executor.hpp"
#include <iostream>
#include <unistd.h>

namespace {
class MetadataOnly final : public lemo::FileIO {
public:
    std::string read_metadata(const std::string &) const override { return "metadata"; }
    std::string canonical_uri(const std::string &uri) const override { return uri; }
    std::string scan_location(const std::string &uri) const override { return uri; }
};
class NativeProvider final : public lemo::DuckDBFileIO {
public:
    mutable unsigned calls = 0;
    mutable const lemo::DuckDBExecutor *configured = nullptr;
    std::exception_ptr failure;
    std::string read_metadata(const std::string &) const override { return "metadata"; }
    std::string canonical_uri(const std::string &uri) const override { return uri; }
    std::string scan_location(const std::string &uri) const override { return uri; }
    void configure(lemo::DuckDBExecutor &executor) const override {
        ++calls;
        configured = &executor;
        if (failure) std::rethrow_exception(failure);
    }
};
}
static int run_contract_scenario(int argc, char **argv) {
    const auto root = std::filesystem::temp_directory_path() /
        ("lemo-file-capability-" + std::to_string(getpid()));
    struct Cleanup {
        std::filesystem::path path;
        ~Cleanup() { std::error_code error; std::filesystem::remove_all(path, error); }
    } cleanup{root};
    try {
        if (argc != 2) throw std::runtime_error("expected FileIO capability case");
        lemo::DuckDBExecutor executor((root / "spill").string());
        const std::string name = argv[1];
        if (name == "metadata-only") {
            MetadataOnly metadata;
            bool rejected = false;
            try { lemo::configure_file_io_engine(metadata, executor); }
            catch (const std::invalid_argument &error) {
                rejected = std::string(error.what()) == "FileIO requires an explicit DuckDB scan adapter";
            }
            if (!rejected) throw std::runtime_error("metadata-only provider silently skipped required setup");
        } else if (name == "native") {
            NativeProvider provider;
            lemo::configure_file_io_engine(provider, executor);
            if (provider.calls != 1 || provider.configured != &executor)
                throw std::runtime_error("native provider did not configure the caller's executor exactly once");
        } else if (name == "failure") {
            NativeProvider provider;
            provider.failure = std::make_exception_ptr(std::logic_error("native setup failed"));
            std::exception_ptr received;
            try { lemo::configure_file_io_engine(provider, executor); }
            catch (...) { received = std::current_exception(); }
            if (received != provider.failure || provider.calls != 1)
                throw std::runtime_error("native setup failure was replaced or retried");
        } else throw std::runtime_error("unknown FileIO capability case");
        lemo::LocalFileIO local;
        lemo::configure_file_io_engine(local, executor);
        if (executor.query("SELECT 42").rows != 1)
            throw std::runtime_error("FileIO capability setup damaged the executor");
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(FileIoCapabilityTest, failure) {
    char program[] = "file_io_capability_test";
    char scenario[] = "failure";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(FileIoCapabilityTest, metadata_only) {
    char program[] = "file_io_capability_test";
    char scenario[] = "metadata-only";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(FileIoCapabilityTest, native) {
    char program[] = "file_io_capability_test";
    char scenario[] = "native";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
