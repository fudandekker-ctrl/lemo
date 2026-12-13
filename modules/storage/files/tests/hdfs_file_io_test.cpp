#include "gtest_runner.hpp"
#include "lemo/storage/file_io_engine.hpp"
#include "lemo/common/cancelled.hpp"
#include <iostream>

static int run_contract_scenario(int argc, char **argv) {
    try {
        if (argc != 2) throw std::runtime_error("expected an HDFS FileIO case");
        lemo::HdfsFileIO io("http://127.0.0.1:1", "warehouse");
        const std::string name = argv[1];
        const std::string uri = "hdfs://warehouse/metadata.json";
        if (name == "identity") {
            if (io.canonical_uri(uri) != uri) throw std::runtime_error("HDFS identity changed");
        } else if (name == "namespace") {
            bool rejected = false;
            try { (void)io.canonical_uri("hdfs://other/metadata.json"); }
            catch (const std::invalid_argument &error) {
                rejected = std::string(error.what()) == "HDFS FileIO namespace mismatch";
            }
            if (!rejected || io.canonical_uri(uri) != uri)
                throw std::runtime_error("HDFS namespace rejection damaged its valid namespace");
        } else if (name == "stopped-location") {
            io.request_stop();
            io.request_stop();
            bool cancelled = false;
            try { (void)io.scan_location(uri); } catch (const lemo::Cancelled &) { cancelled = true; }
            if (!cancelled || io.canonical_uri(uri) != uri)
                throw std::runtime_error("HDFS stop lost its scan fence or durable identity");
        } else throw std::runtime_error("unknown HDFS FileIO case");
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(HdfsFileIoTest, identity) {
    char program[] = "hdfs_file_io_test";
    char scenario[] = "identity";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(HdfsFileIoTest, namespace) {
    char program[] = "hdfs_file_io_test";
    char scenario[] = "namespace";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(HdfsFileIoTest, stopped_location) {
    char program[] = "hdfs_file_io_test";
    char scenario[] = "stopped-location";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
