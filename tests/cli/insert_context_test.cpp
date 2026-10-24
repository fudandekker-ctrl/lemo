#include "cspark/cli/insert_execution.hpp"
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <unistd.h>

namespace fs = std::filesystem;
using namespace cspark;
namespace {
void check(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}
void rejects(const std::function<void()> &action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("invalid INSERT context accepted");
}
std::string read(const fs::path &path) {
    std::ifstream in(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}
}
int main() {
    const auto root = fs::temp_directory_path() / ("cspark-insert-context-" + std::to_string(getpid()));
    try {
        check(fs::create_directory(root), "test directory exists");
        ExecutionPlan plan;
        PlanStage stage; stage.operation = TaskOperation::WriteTable;
        stage.legacy.input_schema = cspark::raw_schema(); stage.legacy.output_schema = raw_schema(); stage.legacy.local_sql = "SELECT * FROM input";
        stage.tasks = {{0, {{{}, {}, {}, true}}, {0, 0}}};
        plan.stages = {stage};
        InsertRecoveryContext original{"q-1", Endpoint::parse("127.0.0.1:18080"), "table-uuid",
            {"orders", 7, "request-1", 1234, 1792600000000, "", root / "write files", root / "extensions"},
            "local", ""};
        for (const auto &storage : {"local", "s3"}) {
            auto expected = original; expected.storage = storage;
            if (expected.storage == "s3") expected.s3_prefix = "s3://bucket/new-write";
            const auto job = root / storage; fs::create_directory(job);
            save_insert_context(job, expected, plan);
            const auto actual = read_insert_context(job, expected.query_id, plan);
            check(actual.query_id == expected.query_id && actual.catalog.str() == expected.catalog.str() &&
                actual.table_id == expected.table_id && actual.storage == expected.storage &&
                actual.s3_prefix == expected.s3_prefix, "identity round trip differs");
            const auto &a = actual.request; const auto &e = expected.request;
            check(a.table == e.table && a.expected_revision == e.expected_revision && a.request_id == e.request_id &&
                a.snapshot_id == e.snapshot_id && a.timestamp_ms == e.timestamp_ms && a.select_sql.empty() &&
                a.output_directory == e.output_directory && a.extension_directory == e.extension_directory,
                "request round trip differs");
            rejects([&] { save_insert_context(job, expected, plan); });
            rejects([&] { read_insert_context(job, "other-query", plan); });
            auto changed = plan; changed.stages[0].legacy.output_schema[0].id = 99;
            rejects([&] { read_insert_context(job, expected.query_id, changed); });
        }
        const auto canonical = read(root / "local" / "insert.context");
        auto negative = canonical; negative.replace(negative.find(" 7 "), 3, " -1 ");
        auto overflow = canonical; overflow.replace(overflow.find(" 7 "), 3, " 9223372036854775808 ");
        auto unquoted = canonical; unquoted.replace(unquoted.find("\"orders\""), 8, "orders");
        const auto corrupt = root / "corrupt"; fs::create_directory(corrupt);
        for (const auto &text : {canonical + "garbage", canonical + '\0', canonical.substr(0, canonical.size() / 2),
                                negative, overflow, unquoted, std::string(65537, 'x')}) {
            fs::remove(corrupt / "insert.context");
            { std::ofstream out(corrupt / "insert.context", std::ios::binary); out << text; }
            rejects([&] { read_insert_context(corrupt, original.query_id, plan); });
        }
        const auto invalid = root / "invalid"; fs::create_directory(invalid);
        auto bad = original; bad.storage = "hdfs";
        rejects([&] { save_insert_context(invalid, bad, plan); });
        bad = original; bad.s3_prefix = "s3://bucket/key";
        rejects([&] { save_insert_context(invalid, bad, plan); });
        bad.storage = "s3"; bad.s3_prefix += '/';
        rejects([&] { save_insert_context(invalid, bad, plan); });
        bad = original; bad.request.output_directory = "relative";
        rejects([&] { save_insert_context(invalid, bad, plan); });
        bad = original; bad.request.select_sql = "SELECT 1";
        rejects([&] { save_insert_context(invalid, bad, plan); });
        auto query_plan = plan; query_plan.stages[0].operation = TaskOperation::ScanProject;
        rejects([&] { save_insert_context(invalid, original, query_plan); });
        { std::ofstream out(invalid / "insert.context.tmp"); out << "interrupted"; }
        rejects([&] { save_insert_context(invalid, original, plan); });
        rejects([&] { read_insert_context(invalid, original.query_id, plan); });
        fs::remove_all(root);
        std::cout << "INSERT recovery context checks passed\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << "\nretained " << root << '\n'; return 1;
    }
}
