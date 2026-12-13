#include "gtest_runner.hpp"
#include "../../../../tests/native_resource_fixture.hpp"
#include "lemo/worker/task_execution.hpp"
#include "lemo/worker/block_store.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <unistd.h>

namespace {
namespace fs = std::filesystem;
struct ExecutionMode { const char *name; lemo::PartitionWriteMode mode; bool managed; };
class WorkerExecutionUnit : public testing::TestWithParam<ExecutionMode> {
protected:
    fs::path root;
    lemo::TaskSpec spec;
    void SetUp() override {
        std::string pattern = (fs::temp_directory_path() / "lemo-cluster-ut-XXXXXX").string();
        auto *made = mkdtemp(pattern.data());
    ASSERT_NE(made, nullptr); root = made;
        spec.identity = {"query", 0, 1, 0}; spec.output_directory = root / "output";
        spec.native_fragment = lemo::test::resource_fragment_fixture(); spec.output_ports = {{0, lemo::OutputLayout::Single, 1, 0, 0}};
    }
    void TearDown() override { if (!HasFailure()) fs::remove_all(root); }
};
TEST_P(WorkerExecutionUnit, PublishesFixedTaskRowsManifestAndReceiptAtomically) {
    lemo::DuckDBExecutor executor((root / "spill").string()); std::vector<std::string> hashes;
    std::vector<lemo::MaterializedShuffleBlock> blocks;
    auto storage = GetParam().managed ? std::make_shared<lemo::ShuffleBlockStore>(root / "blocks", 0, 1024 * 1024) : nullptr;
    lemo::execute_task(spec, &executor, GetParam().mode, &hashes, {}, {}, false, &blocks, storage);
    EXPECT_FALSE(fs::exists(spec.output_directory.string() + ".tmp"));
    const auto manifest = lemo::read_result_manifest(spec.output_directory / "manifest.txt");
    EXPECT_EQ(manifest.identity, spec.identity);
    ASSERT_EQ(manifest.outputs.size(), 1u);
    EXPECT_EQ(manifest.outputs[0].rows, 1u);
    ASSERT_EQ(hashes.size(), 1u);
    ASSERT_EQ(blocks.size(), 1u);
    EXPECT_EQ(blocks[0].sha256, hashes[0]);
    EXPECT_EQ(blocks[0].bytes, manifest.outputs[0].bytes);
    fs::path file = blocks[0].file;
    if (blocks[0].buffer) {
        file = root / "extracted.parquet"; lemo::publish_local_buffer(*blocks[0].buffer, file);
    }
    EXPECT_EQ(lemo::fingerprint_local_file(file).sha256, hashes[0]);
    std::vector<int64_t> rows;
    executor.query("SELECT CAST(value AS BIGINT) FROM read_parquet(" + lemo::sql_string(file.string()) + ")", [&](auto chunk) {
        auto *data = static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)));
        for (idx_t i = 0; i < duckdb_data_chunk_get_size(chunk); ++i) rows.push_back(data[i]); return true;
    });
    EXPECT_EQ(rows, std::vector<int64_t>{42});
    const auto before = lemo::encode_result_manifest(manifest);
    EXPECT_THROW(lemo::execute_task(spec, &executor, GetParam().mode), std::runtime_error);
    EXPECT_EQ(lemo::encode_result_manifest(lemo::read_result_manifest(spec.output_directory / "manifest.txt")), before);
}
TEST_P(WorkerExecutionUnit, CancelledExecutorLeavesNoCandidateAndFreshConnectionCanRetry) {
    lemo::DuckDBExecutor stopped((root / "spill").string()); stopped.request_stop();
    EXPECT_THROW(lemo::execute_task(spec, &stopped, GetParam().mode), lemo::Cancelled);
    EXPECT_FALSE(fs::exists(spec.output_directory));
    EXPECT_FALSE(fs::exists(spec.output_directory.string() + ".tmp"));
    lemo::DuckDBExecutor fresh((root / "fresh").string());
    EXPECT_NO_THROW(lemo::execute_task(spec, &fresh, GetParam().mode));
    EXPECT_EQ(lemo::read_result_manifest(spec.output_directory / "manifest.txt").outputs.at(0).rows, 1u);
}
INSTANTIATE_TEST_SUITE_P(Modes, WorkerExecutionUnit, testing::Values(
    ExecutionMode{"ImmediateFile", lemo::PartitionWriteMode::Immediate, false},
    ExecutionMode{"BufferedFile", lemo::PartitionWriteMode::Buffered, false},
    ExecutionMode{"ImmediateManaged", lemo::PartitionWriteMode::Immediate, true},
    ExecutionMode{"BufferedManaged", lemo::PartitionWriteMode::Buffered, true}), [](const auto &info) { return info.param.name; });
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
