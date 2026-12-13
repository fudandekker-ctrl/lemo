#include "gtest_runner.hpp"
#include "lemo/storage/file_io.hpp"
#include <iostream>
#include <string>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
void rejects_uri(const std::string &uri, const std::string &expected) {
    lemo::LocalFileIO io;
    for (const bool scan : {false, true}) {
        bool rejected = false;
        try {
            if (scan) (void)io.scan_location(uri);
            else (void)io.canonical_uri(uri);
        } catch (const std::runtime_error &error) {
            rejected = std::string(error.what()) == expected;
        }
        require(rejected, "invalid URI escaped the expected FileIO validation");
    }
}
}
static int run_contract_scenario(int argc, char **argv) {
    try {
        require(argc == 2, "expected a LocalFileIO case");
        const std::string name = argv[1];
        if (name == "empty") {
            rejects_uri("", "scan planner: invalid URI");
        } else if (name == "embedded-nul") {
            rejects_uri(std::string("/tmp/a\0b", 8), "scan planner: invalid URI");
        } else if (name == "remote") {
            for (const auto *uri : {"s3://bucket/key", "hdfs://host/key"})
                rejects_uri(uri, "scan planner: local FileIO does not support remote URI");
        } else if (name == "non-normalized") {
            for (const auto *uri : {"/tmp/a/../b", "/tmp/./b", "relative/b"})
                rejects_uri(uri, "scan planner: expected normalized absolute local path");
        } else if (name == "identity") {
            lemo::LocalFileIO io;
            const std::string path = "/tmp/lemo metadata 'quoted'.json";
            require(io.canonical_uri(path) == path &&
                io.canonical_uri("file://" + path) == path &&
                io.scan_location("file://" + path) == path,
                "file URI alias changed durable identity or read location");
        } else {
            throw std::runtime_error("unknown LocalFileIO case");
        }
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(LocalFileIoTest, embedded_nul) {
    char program[] = "local_file_io_test";
    char scenario[] = "embedded-nul";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(LocalFileIoTest, empty) {
    char program[] = "local_file_io_test";
    char scenario[] = "empty";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(LocalFileIoTest, identity) {
    char program[] = "local_file_io_test";
    char scenario[] = "identity";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(LocalFileIoTest, non_normalized) {
    char program[] = "local_file_io_test";
    char scenario[] = "non-normalized";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(LocalFileIoTest, remote) {
    char program[] = "local_file_io_test";
    char scenario[] = "remote";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
