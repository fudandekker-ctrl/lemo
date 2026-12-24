#include "gtest_runner.hpp"
#include "log_capture.hpp"
#include "lemo/common/query_trace.h"
#include "lemo/worker/duckdb_shuffle_writer.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/common/fingerprint.hpp"
#include <algorithm>
#include <unistd.h>

namespace {
namespace fs = std::filesystem;
struct WriterMode { const char *name; lemo::OutputLayout layout; lemo::PartitionWriteMode mode; };
class ShuffleWriterUnit : public testing::TestWithParam<WriterMode> {
protected:
    fs::path root;
    void SetUp() override {
        std::string pattern = (fs::temp_directory_path() / "lemo-cluster-ut-XXXXXX").string();
        auto *made = mkdtemp(pattern.data());
    ASSERT_NE(made, nullptr); root = made; fs::create_directory(root / "output");
    }
    void TearDown() override { if (!HasFailure()) fs::remove_all(root); }
    static std::vector<std::string> rows(lemo::DuckDBExecutor &executor, const std::string &sql) {
        std::vector<std::string> values;
        executor.query(sql, [&](auto chunk) {
            const auto vector = duckdb_data_chunk_get_vector(chunk, 0); const auto *data = static_cast<const int64_t *>(duckdb_vector_get_data(vector));
            auto *validity = duckdb_vector_get_validity(vector);
            for (idx_t i = 0; i < duckdb_data_chunk_get_size(chunk); ++i) values.push_back(!validity || duckdb_validity_row_is_valid(validity, i) ? std::to_string(data[i]) : "NULL");
            return true;
        });
        std::sort(values.begin(), values.end()); return values;
    }
};
TEST_P(ShuffleWriterUnit, RoutesNullAndDuplicateRowsWithExactOutputCoordinates) {
    lemo::DuckDBExecutor executor((root / "spill").string()); lemo::StorageSchema schema{{1, "value", {lemo::StorageTypeId::BigInt}, true}};
    const auto layout = GetParam().layout;
    if (layout == lemo::OutputLayout::Range) schema.push_back({2, "bucket", {lemo::StorageTypeId::BigInt}, false});
    lemo::TaskOutputPort port{7, layout, 2, 0, layout == lemo::OutputLayout::Range ? 2u : layout == lemo::OutputLayout::RoundRobin ? 0u : 1u};
    struct WriterTrace {
        lemo::test::WorkerLogCapture logs{std::cout};
        int previous = lemo_query_trace_exchange(1);
        ~WriterTrace() { lemo_query_trace_exchange(previous); }
    } trace;
    lemo::DuckDBShuffleWriter writer(executor, schema, port, root / "output", root / "output", false, GetParam().mode);
    uint32_t next = 0; lemo::NativeRangeContract range; range.buckets = 2; range.bucket_column = 1; range.keys = {{0, false, true}};
    const std::string input = "SELECT value FROM (VALUES (NULL::BIGINT),(0::BIGINT),(0::BIGINT),(10::BIGINT)) t(value)";
    executor.query(layout == lemo::OutputLayout::Range ? "SELECT value, 0::BIGINT AS lo, 10::BIGINT AS hi FROM (" + input + ")" : input, [&](auto chunk) {
        if (layout == lemo::OutputLayout::RoundRobin) writer.append_round_robin(chunk, next);
        else if (layout == lemo::OutputLayout::Range) writer.append_range(chunk, range);
        else writer.append(chunk);
        return true;
    });
    std::vector<std::string> hashes; std::vector<lemo::MaterializedShuffleBlock> blocks; const auto outputs = writer.finish(&hashes, &blocks);
    const auto timing = trace.logs.text();
    EXPECT_NE(timing.find(R"("event":"shuffle_writer_timing")"), std::string::npos);
    EXPECT_NE(timing.find(R"("buffered":1,)"), std::string::npos);
    EXPECT_NE(timing.find(R"("buckets":2,)"), std::string::npos);
    ASSERT_EQ(outputs.size(), 2u);
    ASSERT_EQ(hashes.size(), 2u);
    ASSERT_EQ(blocks.size(), 2u);
    for (uint32_t bucket = 0; bucket < 2; ++bucket) {
        EXPECT_EQ(outputs[bucket].port, 7u);
    EXPECT_EQ(outputs[bucket].partition, bucket);
        EXPECT_EQ(blocks[bucket].sha256, hashes[bucket]);
    EXPECT_EQ(lemo::fingerprint_local_file(outputs[bucket].path).sha256, hashes[bucket]);
        const auto actual = rows(executor, "SELECT value FROM read_parquet(" + lemo::sql_string(outputs[bucket].path.string()) + ")");
        std::vector<std::string> expected;
        if (layout == lemo::OutputLayout::RoundRobin) expected = bucket == 0 ? std::vector<std::string>{"NULL", "0"} : std::vector<std::string>{"0", "10"};
        else if (layout == lemo::OutputLayout::Range) expected = bucket == 0 ? std::vector<std::string>{"NULL", "0", "0"} : std::vector<std::string>{"10"};
        else expected = rows(executor, "SELECT value FROM (" + input + ") WHERE hash(value)%2=" + std::to_string(bucket));
        std::sort(expected.begin(), expected.end());
    EXPECT_EQ(actual, expected);
    EXPECT_EQ(outputs[bucket].rows, expected.size());
    }
    if (layout == lemo::OutputLayout::RoundRobin) EXPECT_EQ(next, 0u);
}
INSTANTIATE_TEST_SUITE_P(Modes, ShuffleWriterUnit, testing::Values(
    WriterMode{"RoundRobinImmediate", lemo::OutputLayout::RoundRobin, lemo::PartitionWriteMode::Immediate},
    WriterMode{"RoundRobinBuffered", lemo::OutputLayout::RoundRobin, lemo::PartitionWriteMode::Buffered},
    WriterMode{"RangeImmediate", lemo::OutputLayout::Range, lemo::PartitionWriteMode::Immediate},
    WriterMode{"RangeBuffered", lemo::OutputLayout::Range, lemo::PartitionWriteMode::Buffered},
    WriterMode{"HashImmediate", lemo::OutputLayout::Hash, lemo::PartitionWriteMode::Immediate},
    WriterMode{"HashBuffered", lemo::OutputLayout::Hash, lemo::PartitionWriteMode::Buffered}), [](const auto &info) { return info.param.name; });
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
