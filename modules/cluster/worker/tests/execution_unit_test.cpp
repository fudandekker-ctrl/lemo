#include "gtest_runner.hpp"
#include "../src/task_activity.hpp"
#include "../src/table_write.hpp"
#include "../../../../tests/native_resource_fixture.hpp"
#include "lemo/worker/task_execution.hpp"
#include "lemo/worker/block_store.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "lemo/common/query_trace.h"
#include "lemo/executor/native_plan.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/client_context_state.hpp>
#include "lemo/storage/immutable_file.hpp"
#include <unistd.h>

namespace {
namespace fs = std::filesystem;
using lemo::worker_detail::TaskActivity;
using Event = TaskActivity::Event;

TEST(WorkerTableWrite, RegisteredS3UploadsNeverRequireANativeHdfsWriter) {
    lemo::TaskSpec task;
    auto &table = task.table_output.emplace();
    table.destination = "s3://warehouse/tables/t/data/op";
    table.upload_registry = "127.0.0.1:7001";
    EXPECT_FALSE(lemo::worker_detail::use_native_table_writer(task));
    table.identity_partition_source = 1;
    EXPECT_FALSE(lemo::worker_detail::use_native_table_writer(task));
}

TEST(WorkerTaskActivity, UnionsNestedAndConcurrentTasksOutsideEachThreadsWriter) {
    TaskActivity clock;
    const auto a = std::this_thread::get_id();
    const std::thread::id b{};
    clock.observe(a, Event::Start, 10);
    clock.observe(a, Event::Start, 11);
    clock.observe(a, Event::EnterWriter, 12);
    clock.observe(b, Event::Start, 13);
    clock.observe(a, Event::LeaveWriter, 15);
    clock.observe(a, Event::Stop, 17);
    clock.observe(b, Event::Stop, 18);
    clock.observe(a, Event::Stop, 20);
    clock.observe(a, Event::EnterWriter, 21);
    clock.observe(a, Event::LeaveWriter, 28);
    clock.observe(b, Event::Start, 30);
    clock.observe(b, Event::Stop, 35);
    const auto result = clock.summary();
    ASSERT_TRUE(result);
    EXPECT_EQ(result->first_ns, 10u);
    EXPECT_EQ(result->last_ns, 35u);
    EXPECT_EQ(result->starts, 4u);
    EXPECT_EQ(result->active_ns, 14u); // [10,12), [13,20), [30,35)
    EXPECT_EQ(result->between_tasks_ns, 10u);
    EXPECT_EQ(result->longest_gap_begin_ns, 20u);
    EXPECT_EQ(result->longest_gap_ns, 10u);
}

TEST(WorkerTaskActivity, ClosesOnlyGapsBetweenOutermostTasks) {
    TaskActivity clock;
    const auto thread = std::this_thread::get_id();
    using Edge = TaskActivity::GapEdge;
    EXPECT_EQ(clock.observe(thread, Event::Start, 0), Edge::None);
    clock.observe(thread, Event::Start, 2);
    EXPECT_EQ(clock.observe(thread, Event::Stop, 5), Edge::None);
    EXPECT_EQ(clock.observe(thread, Event::Stop, 9), Edge::Begin);
    EXPECT_EQ(clock.observe(thread, Event::Start, 12), Edge::NewLongest);
    clock.observe(thread, Event::Stop, 13);
    EXPECT_EQ(clock.observe(thread, Event::Start, 21), Edge::NewLongest);
    clock.observe(thread, Event::Stop, 23);
    EXPECT_EQ(clock.observe(thread, Event::Start, 31), Edge::None);
    clock.observe(thread, Event::Stop, 32);
    clock.observe(thread, Event::EnterWriter, 50);
    clock.observe(thread, Event::LeaveWriter, 55);
    const auto result = clock.summary();
    ASSERT_TRUE(result);
    EXPECT_EQ(result->between_tasks_ns, 19u);
    EXPECT_EQ(result->longest_gap_begin_ns, 13u);
    EXPECT_EQ(result->longest_gap_ns, 8u);
    EXPECT_EQ(result->active_ns, 13u);
}

TEST(WorkerTaskActivity, RejectsMissingUnbalancedOrReversedEvents) {
    TaskActivity clock;
    const auto thread = std::this_thread::get_id();
    EXPECT_FALSE(clock.summary());
    clock.observe(thread, Event::Start, 10);
    EXPECT_FALSE(clock.summary());
    clock.observe(thread, Event::Stop, 9);
    EXPECT_FALSE(clock.summary());
    TaskActivity mismatch;
    mismatch.observe(thread, Event::Stop, 10);
    mismatch.observe(thread, Event::Start, 11);
    mismatch.observe(thread, Event::Stop, 12);
    EXPECT_FALSE(mismatch.summary());
}

struct ExecutionMode { const char *name; lemo::PartitionWriteMode mode; bool managed; };
class WorkerTaskFixture : public testing::Test {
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
TEST_F(WorkerTaskFixture, RemovesActivityObserverOnWriterFailureAndSameConnectionRetry) {
    struct TraceScope {
        int previous = lemo_query_trace_exchange(1);
        ~TraceScope() { lemo_query_trace_exchange(previous); }
    } trace;
    struct FailingOutput : lemo::BlockSinkFactory {
        duckdb::shared_ptr<duckdb::ClientContext> context;
        bool observed = false;

        bool attached() const {
            return bool(context->registered_state->Get<duckdb::ClientContextState>("lemo.worker.fragment_activity"));
        }
        std::unique_ptr<lemo::BlockSink> create(const std::string &) override {
            observed = attached();
            throw std::runtime_error("injected output open failure");
        }
    };
    lemo::DuckDBExecutor executor((root / "spill").string());
    auto output = std::make_shared<FailingOutput>();
    executor.query(lemo::DuckDBPlan{[&](duckdb::Connection &connection) {
        output->context = connection.context;
        return connection.ExtractPlan("SELECT 1");
    }});
    std::vector<lemo::MaterializedShuffleBlock> blocks;
    ASSERT_FALSE(output->attached());
    try {
        lemo::execute_task(spec, &executor, lemo::PartitionWriteMode::Immediate, nullptr, {}, {}, false,
                           &blocks, output);
        FAIL() << "writer failure did not reach the caller";
    } catch (const std::exception &error) {
        EXPECT_NE(std::string(error.what()).find("injected output open failure"), std::string::npos) << error.what();
    }
    EXPECT_TRUE(output->observed);
    EXPECT_TRUE(blocks.empty());
    EXPECT_FALSE(output->attached());
    EXPECT_FALSE(fs::exists(spec.output_directory));
    EXPECT_FALSE(fs::exists(spec.output_directory.string() + ".tmp"));
    ASSERT_NO_THROW(lemo::execute_task(spec, &executor));
    EXPECT_FALSE(output->attached());
    EXPECT_EQ(lemo::read_result_manifest(spec.output_directory / "manifest.txt").outputs.at(0).rows, 1u);
}

class WorkerExecutionUnit : public WorkerTaskFixture, public testing::WithParamInterface<ExecutionMode> {};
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
