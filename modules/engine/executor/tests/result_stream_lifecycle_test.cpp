#include "gtest_runner.hpp"
#include "lemo/executor/result_stream.hpp"
#include <filesystem>
#include <iostream>
#include <unistd.h>
#include <cstdlib>
#include <vector>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
}
void run_contract(const std::string &name,const std::filesystem::path &root) {
    auto instance = std::make_shared<lemo::DuckDBInstance>((root / "spill").string(), lemo::ExecutorResources{});
    lemo::DuckDBExecutor writer(instance);
    const auto file = root / "empty.parquet";
    writer.query("COPY (SELECT 1::BIGINT AS value WHERE false) TO " +
        lemo::sql_string(file.string()) + " (FORMAT PARQUET)");
    const lemo::LogicalSchema schema{{1, "value", {}, false}};
    if (name == "empty-eof") {
        for (const auto start : {lemo::ResultStreamStart::Immediate, lemo::ResultStreamStart::Deferred}) {
            lemo::ParquetResultStream reader(instance, file.string(), schema, start);
            require(!reader.next() && !reader.next(), "empty stream did not retain EOF");
        }
    } else if (name == "stop-after-eof") {
        lemo::ParquetResultStream reader(instance, file.string(), schema);
        require(!reader.next(), "empty result produced a row");
        reader.request_stop();
        reader.request_stop();
        bool cancelled = false;
        try { (void)reader.next(); } catch (const lemo::Cancelled &) { cancelled = true; }
        require(cancelled, "EOF hid a permanent cancellation");
        require(writer.query("SELECT 42").rows == 1, "stream cancellation stopped its sibling connection");
    } else if (name == "schema-name") {
        auto wrong = schema;
        wrong.front().name = "other";
        bool rejected = false;
        try {
            lemo::ParquetResultStream reader(instance, file.string(), wrong, lemo::ResultStreamStart::Deferred);
            (void)reader.next();
        } catch (const std::runtime_error &error) {
            rejected = std::string(error.what()) == "result schema changed";
        }
        require(rejected, "empty result accepted a changed column name");
        lemo::ParquetResultStream healthy(instance, file.string(), schema);
        require(!healthy.next(), "schema failure damaged another result stream");
    } else {
        throw std::runtime_error("unknown result lifecycle case");
    }
}

static int run_contract_scenario(int argc, char **argv) {
    std::filesystem::path root;
    try {
        require(argc == 2, "expected a result lifecycle case");
        auto pattern=(std::filesystem::temp_directory_path()/"lemo-result-lifecycle-XXXXXX").string();
        std::vector<char> name(pattern.begin(),pattern.end());name.push_back('\0');
        const auto *created=::mkdtemp(name.data());
        require(created!=nullptr,"cannot create result lifecycle fixture");
        root=created;
        run_contract(argv[1],root);
        std::error_code error;std::filesystem::remove_all(root,error);
        require(!error,"cannot remove result lifecycle fixture");
        std::cout << "PASS " << argv[1] << '\n';
    } catch(const std::exception &error) {
        std::cerr << error.what() << '\n';
        if(!root.empty())std::cerr << "retained result fixture: " << root << '\n';
        return 1;
    }
    return 0;
}

TEST(ResultStreamLifecycleTest, empty_eof) {
    char program[] = "result_stream_lifecycle_test";
    char scenario[] = "empty-eof";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(ResultStreamLifecycleTest, schema_name) {
    char program[] = "result_stream_lifecycle_test";
    char scenario[] = "schema-name";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(ResultStreamLifecycleTest, stop_after_eof) {
    char program[] = "result_stream_lifecycle_test";
    char scenario[] = "stop-after-eof";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
