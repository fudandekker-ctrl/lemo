#include "gtest_runner.hpp"
#include "../../../../../tests/native_query_fixture.hpp"
#include "../../../../../tests/registered_cluster_fixture.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/native_planning/fragment_read.hpp"
#include "lemo/native_planning/runtime.hpp"
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>

namespace {
using namespace lemo;
namespace fs = std::filesystem;

class FragmentRead : public testing::Test {
protected:
    const LogicalSchema schema{{17, "k", {}, true}, {28, "v", {}, true}};
    fs::path root;
    std::unique_ptr<DuckDBExecutor> oracle;

    void SetUp() override {
        auto path = (fs::temp_directory_path() / "lemo-fragment-read-XXXXXX").string();
        ASSERT_NE(::mkdtemp(path.data()), nullptr);
        root = path;
        oracle = std::make_unique<DuckDBExecutor>((root / "oracle").string());
    }

    void TearDown() override {
        oracle.reset();
        if (root.empty()) return;
        std::error_code error;
        fs::remove_all(root, error);
        EXPECT_FALSE(error) << error.message();
    }

    fs::path input(const std::string &name, const std::string &values) {
        const auto path = root / (name + ".parquet");
        oracle->query("COPY (SELECT k::BIGINT k, v::BIGINT v FROM (VALUES " + values +
            ") t(k,v)) TO " + sql_string(path.string()) + " (FORMAT PARQUET)");
        return path;
    }

    ExecutionPlan compile(const NativeQuery &query, const TableCatalog &tables) {
        NativePlanningRuntime runtime;
        return compile_fragment_read(query, tables, runtime, 4);
    }

    void expect_result(const ExecutionPlan &plan, const std::string &expected) {
        // No planning connection survives. Exercise both plan interchange and
        // real Worker dispatch, including the selected result's file contents.
        const auto restored = decode_plan(encode_plan(plan, "fragment-read"), "fragment-read");
        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker");
        worker.start();
        test::RegisteredCoordinator coordinator(root / "job", {worker.endpoint()});
        const auto artifact = coordinator.execute(restored);
        const auto actual = "SELECT * FROM read_parquet(" + sql_string(artifact.string()) + ")";
        EXPECT_EQ(oracle->query("(" + actual + " EXCEPT ALL " + expected + ") UNION ALL (" +
            expected + " EXCEPT ALL " + actual + ")").rows, 0U);
    }
};

TEST_F(FragmentRead, ProjectionPreservesRepeatedColumnsAndRows) {
    const TableDefinition table({input("input", "(NULL,2),(1,3),(1,3),(2,0),(3,NULL)")}, schema);
    auto query = test::scan_query_fixture("t", table);
    const auto key = test::query_column(query, 1, "k");
    const auto value = test::query_column(query, 1, "v");
    query.native_blocks.front().filter = comparison_expression(">", value, integer_expression(0));
    test::query_outputs(query, {{"k", key}, {"a", value}, {"b", value}});
    const auto plan = compile(query, {{"t", table}});
    ASSERT_EQ(plan.stages.size(), 1U);
    const auto &stage = plan.stages.front();
    EXPECT_TRUE(stage.exchanges.empty());
    ASSERT_EQ(stage.tasks.size(), 1U);
    EXPECT_EQ(stage_output_schema(stage), scalar_storage_schema(query.native_blocks.front().output_schema));
    expect_result(plan, "SELECT * FROM (VALUES (NULL,2,2),(1,3,3),(1,3,3)) t(k,a,b)");
}

TEST_F(FragmentRead, TypedEmptyInputStillRunsTheGlobalAggregate) {
    TableDefinition table({}, schema);
    table.empty_source = true;
    auto query = test::scan_query_fixture("t", table);
    auto &block = query.native_blocks.front();
    block.aggregation = true;
    const LogicalType count{LogicalTypeId::BigInt};
    block.aggregates = {{"count_star", count, {}, false, {}}};
    test::query_outputs(query, {{"n", test::aggregate_reference(count, 1, false)}});
    const auto plan = compile(query, {{"t", table}});
    ASSERT_EQ(plan.stages.size(), 1U);
    EXPECT_TRUE(plan.stages.front().exchanges.empty());
    EXPECT_TRUE(plan.stages.front().tasks.at(0).inputs.at(0).empty);
    expect_result(plan, "SELECT 0::BIGINT AS n");
}

TEST_F(FragmentRead, RejectsAStaleFixedSchemaBeforeDispatch) {
    TableDefinition table({root / "never-open.parquet"}, schema);
    const auto query = test::scan_query_fixture("t", table);
    table.schema.front().id = 42;
    try {
        compile(query, {{"t", table}});
        FAIL() << "stale input accepted";
    } catch (const NativeQueryPlanningError &error) {
        EXPECT_EQ(error.code, "stale_source_signature");
    }
}

NativeQuery grouped(const TableDefinition &table) {
    auto query = test::scan_query_fixture("t", table);
    auto &block = query.native_blocks.front();
    const auto key = test::query_column(query, 1, "k");
    const auto value = test::query_column(query, 1, "v");
    const LogicalType count{LogicalTypeId::BigInt};
    const LogicalType total{LogicalTypeId::Decimal, 38, 0};
    block.aggregation = true;
    block.groups = {key};
    block.aggregates = {{"count_star", count, {}}, {"sum", total, {value}}};
    test::query_outputs(query, {{"k", key}, {"n", test::aggregate_reference(count, 1, false)},
        {"total", test::aggregate_reference(total, 2)}});
    return query;
}

// Same bag in both layouts. NULL keys compare equal for grouping; COUNT(*)
// includes the NULL value and the duplicate, while SUM over only NULLs is NULL.
const std::string totals = "SELECT * FROM (VALUES (1,3,4),(2,1,NULL),(NULL,2,12)) t(k,n,total)";

TEST_F(FragmentRead, CompleteInputNeedsNoGroupingExchange) {
    const TableDefinition table({input("all", "(1,2),(1,2),(1,NULL),(2,NULL),(NULL,5),(NULL,7)")}, schema);
    const auto plan = compile(grouped(table), {{"t", table}});
    ASSERT_EQ(plan.stages.size(), 1U);
    EXPECT_TRUE(plan.stages.front().exchanges.empty());
    expect_result(plan, totals);
}

TEST_F(FragmentRead, DistributedGroupsReadEveryProducerForEachBucket) {
    const TableDefinition table({input("first", "(1,2),(2,NULL),(NULL,5)"),
        input("second", "(1,2),(1,NULL),(NULL,7)")}, schema);
    const auto plan = compile(grouped(table), {{"t", table}});
    ASSERT_EQ(plan.stages.size(), 2U);
    const auto &writer = plan.stages.front();
    ASSERT_EQ(writer.tasks.size(), 2U);
    ASSERT_EQ(writer.exchanges.size(), 1U);
    EXPECT_EQ(writer.exchanges.front().single_key(), 17U);
    ASSERT_EQ(plan.stages.back().tasks.size(), 4U);
    for (const auto &task : plan.stages.back().tasks) {
        ASSERT_EQ(task.inputs.size(), 1U);
        const auto &read = task.inputs.front();
        ASSERT_TRUE(read.shuffle && read.producer);
        EXPECT_EQ(read.producer->stage_id, writer.id);
        EXPECT_EQ(read.producer->partition, task.id);
        EXPECT_EQ(read.shuffle->map_begin, 0U);
        EXPECT_EQ(read.shuffle->map_end, 2U);
        EXPECT_EQ(read.shuffle->bucket_end, task.id + 1);
    }
    auto missing = plan;
    --missing.stages.back().tasks.front().inputs.front().shuffle->map_end;
    EXPECT_THROW(validate_plan(missing), std::exception);
    expect_result(plan, totals);
}

TEST_F(FragmentRead, FileOrderAloneDoesNotCertifyColocation) {
    const TableDefinition table({input("first", "(1,2),(1,2),(1,NULL)"),
        input("second", "(2,NULL),(NULL,5),(NULL,7)")}, schema);
    const auto plan = compile(grouped(table), {{"t", table}});
    ASSERT_EQ(plan.stages.size(), 2U);
    EXPECT_EQ(plan.stages.front().exchanges.at(0).kind, ExchangeKind::Hash);
    expect_result(plan, totals);
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
