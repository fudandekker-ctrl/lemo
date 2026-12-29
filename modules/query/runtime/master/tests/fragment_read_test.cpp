#include "gtest_runner.hpp"
#include "../../../../../tests/native_query_fixture.hpp"
#include "../../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../../tests/selected_output_fixture.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/native_planning/fragment_read.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include <duckdb/main/connection.hpp>
#include "lemo/adaptive/native_planning.hpp"
#include "lemo/master/materialization.hpp"
#include "lemo/master/shuffle_metadata.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/protocol/remote_task.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

namespace {
using namespace lemo;
namespace fs = std::filesystem;

// Observe the actual Worker reads, including empty buckets. A cached page may
// serve both ports of a self-join, so RPC counts are not reader counts.
struct ReadTrace {
    std::mutex mutex;
    std::vector<ShuffleMetadataPage> pages;
    std::vector<RemoteAttempt> attempts;

    void expect_tasks(uint32_t stage, const std::multiset<uint32_t> &expected) const {
        std::multiset<uint32_t> actual;
        for (const auto &attempt : attempts) {
            const auto &id = attempt.identity;
            if (id.stage_id != stage) continue;
            EXPECT_EQ(id.attempt_id, 0u);
            actual.insert(id.task_id);
        }
        EXPECT_EQ(actual, expected);
    }

    using Block = std::tuple<uint32_t, uint32_t, uint32_t, uint32_t>; // map, attempt, port, bucket
    using Reads = std::map<std::string, std::set<Block>>;
    Reads reads(uint32_t stage, uint64_t blocks_per_read) const {
        Reads result;
        for (const auto &page : pages) for (const auto &block : page.blocks) {
            const auto &id = block.identity;
            if (id.producer.stage_id != stage) continue;
            EXPECT_EQ(page.total, blocks_per_read);
            EXPECT_FALSE(page.snapshot.empty());
            EXPECT_EQ(id.snapshot, page.snapshot);
            result[page.snapshot].emplace(id.producer.task_id, id.producer.attempt_id, id.port, id.bucket);
        }
        return result;
    }

    static std::set<Block> blocks(const PlanStage &writer, uint32_t map_zero_attempt = 0) {
        std::set<Block> result;
        for (const auto &task : writer.tasks) {
            const auto &port = task.output_ports.at(0);
            for (uint32_t bucket = 0; bucket < port.buckets; ++bucket)
                result.emplace(task.id, task.id == 0 ? map_zero_attempt : 0u, port.port, bucket);
        }
        return result;
    }

    void expect_complete(const PlanStage &writer, uint64_t blocks_per_read) const {
        expect_tasks(writer.id, {0, 1});
        const auto selected = reads(writer.id, blocks_per_read);
        ASSERT_EQ(selected.size(), 1u);
        EXPECT_EQ(selected.begin()->second, blocks(writer));
    }
};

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

    TableCatalog join_inputs() {
        return {
            {"orders", TableDefinition({input("o1", "(1,5),(2,3)"), input("o2", "(1,7),(NULL,8)")}, schema)},
            {"customers", TableDefinition({input("c1", "(1,10),(2,20)"), input("c2", "(1,10),(NULL,9)")}, schema)}};
    }

    ExecutionPlan compile(const NativeQuery &query, const TableCatalog &tables,
            JoinStrategy strategy = JoinStrategy::Auto) {
        NativePlanningRuntime runtime;
        return compile_fragment_read(query, tables, runtime, 4, strategy);
    }

    void expect_result(const ExecutionPlan &plan, const std::string &expected, bool lose_output = false,
            ReadTrace *trace = nullptr, NetworkOptions options = {}) {
        // No planning connection survives. Exercise both plan interchange and
        // real Worker dispatch, including the selected result's file contents.
        const auto encoded = encode_plan(plan, "fragment-read");
        const auto restored = decode_plan(encoded, "fragment-read");
        const auto worker_root = root / (options.aqe_enabled ? "worker" : "worker-static");
        const auto job = root / (options.aqe_enabled ? "job" : "job-static");
        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", worker_root);
        worker.start();
        std::atomic<bool> injected{false};
        SchedulingHooks hooks;
        if (lose_output) hooks.reserve = [&](const SchedulingWorker &, const TaskIdentity &id) {
            // A final UNION reads the grouped outputs, not the shared map.
            // Remove it before either direct consumer can fetch its first bucket.
            const auto &inputs = restored.stages.at(id.stage_id).tasks.at(id.task_id).inputs;
            const auto direct = std::any_of(inputs.begin(), inputs.end(), [](const auto &input) {
                return input.producer && input.producer->stage_id == 0;
            });
            if (!direct || injected.exchange(true)) return true;
            const auto key = remote_task_key({id.query_id, 0, 0, 0});
            const auto output = worker_root / "tmp" / ("session-" + worker.incarnation()) / "tasks" / key / "output";
            const auto &port = restored.stages.at(0).tasks.at(0).output_ports.at(0);
            for (uint32_t bucket = 0; bucket < port.buckets; ++bucket) {
                const auto file = output / output_file_name(port.port, bucket);
                if (fs::is_regular_file(file) && fs::remove(file)) return true;
            }
            throw std::runtime_error("expected a selected producer block on disk");
        };
        auto observe = [trace](NetworkCoordinator &, const ShuffleMetadataPage &page) {
            if (!trace) return;
            std::lock_guard<std::mutex> lock(trace->mutex);
            trace->pages.push_back(page);
        };
        test::RegisteredCoordinator coordinator(job, {worker.endpoint()}, options, hooks, observe);
        const auto artifact = coordinator.execute(restored);
        if (trace) {
            trace->attempts = coordinator.attempts();
            EXPECT_EQ(encode_plan(restored, "fragment-read"), encoded);
        }
        std::set<uint32_t> initial;
        unsigned repairs = 0;
        for (const auto &attempt : coordinator.attempts()) {
            const auto &id = attempt.identity;
            if (id.stage_id != 0) continue;
            if (!id.attempt_id) {
                EXPECT_TRUE(initial.insert(id.task_id).second);
            } else {
                EXPECT_EQ(id.task_id, 0U);
                EXPECT_EQ(id.attempt_id, 1U);
                ++repairs;
            }
        }
        EXPECT_EQ(initial.size(), restored.stages.at(0).tasks.size());
        EXPECT_EQ(repairs, lose_output ? 1U : 0U);
        if (lose_output) {
            ASSERT_TRUE(injected.load());
            EXPECT_FALSE(fs::exists(job / "mirror"));
        }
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

TEST_F(FragmentRead, RestoreRejectsAConflictingFrozenDialect) {
    const TableDefinition table({root / "never-open.parquet"}, schema);
    auto query = test::scan_query_fixture("t", table);
    query.dialect = NativeQueryDialect::Postgres174V1;
    const auto plan = compile(query, {{"t", table}});
    const auto &fragment = plan.stages.front().native_fragment.value();
    NativePlanningRuntime runtime;
    duckdb::Connection fresh(runtime.database()), frozen(runtime.database());
    ASSERT_NO_THROW(restore_native_task_plan(fresh, fragment));
    EXPECT_EQ(binding_dialect(fresh), SqlDialect::Postgres);
    freeze_native_binding_environment(frozen);
    const auto original = capture_native_binding_environment(frozen);
    try {
        restore_native_task_plan(frozen, fragment);
        FAIL() << "conflicting frozen environment accepted";
    } catch (const std::invalid_argument &error) {
        EXPECT_NE(std::string(error.what()).find("mixed execution environments"), std::string::npos);
    }
    EXPECT_EQ(capture_native_binding_environment(frozen), original);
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

TEST_F(FragmentRead, EmptyGroupedInputDoesNotProduceASyntheticGroup) {
    TableDefinition table({}, schema);
    table.empty_source = true;
    const auto plan = compile(grouped(table), {{"t", table}});
    ASSERT_EQ(plan.stages.size(), 1U);
    EXPECT_TRUE(plan.stages.front().exchanges.empty());
    expect_result(plan, "SELECT NULL::BIGINT k, 0::BIGINT n, NULL::DECIMAL(38,0) AS total WHERE FALSE");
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
    ReadTrace trace;
    ASSERT_NO_FATAL_FAILURE(expect_result(plan, totals, false, &trace));
    trace.expect_complete(writer, 8);
    trace.expect_tasks(plan.result_stage, {0});
}

TEST_F(FragmentRead, FileOrderAloneDoesNotCertifyColocation) {
    const TableDefinition table({input("first", "(1,2),(1,2),(1,NULL)"),
        input("second", "(2,NULL),(NULL,5),(NULL,7)")}, schema);
    const auto plan = compile(grouped(table), {{"t", table}});
    ASSERT_EQ(plan.stages.size(), 2U);
    EXPECT_EQ(plan.stages.front().exchanges.at(0).kind, ExchangeKind::Hash);
    expect_result(plan, totals);
}

NativeQuery joined(const TableCatalog &tables) {
    auto query = test::join_query_fixture(tables, "orders", "customers");
    test::query_outputs(query, {{"amount", test::query_column(query, 1, "v")},
        {"region", test::query_column(query, 2, "v")}});
    return query;
}

const std::string matches = "SELECT * FROM (VALUES (5,10),(5,10),(7,10),(7,10),(3,20)) t(amount,region)";

TEST_F(FragmentRead, CompleteJoinReadsBothSourcesInOneTask) {
    TableCatalog tables{
        {"orders", TableDefinition({input("o", "(1,5),(2,3),(1,7),(NULL,8)")}, schema)},
        {"customers", TableDefinition({input("c", "(1,10),(2,20),(1,10),(NULL,9)")}, schema)}};
    const auto plan = compile(joined(tables), tables);
    ASSERT_EQ(plan.stages.size(), 1U);
    ASSERT_EQ(plan.stages.front().tasks.size(), 1U);
    EXPECT_EQ(plan.stages.front().tasks.front().inputs.size(), 2U);
    expect_result(plan, matches);
}

TEST_F(FragmentRead, ShuffledJoinAlignsBothSidesAndRejectsWrongRouting) {
    const auto tables = join_inputs();
    const auto plan = compile(joined(tables), tables);
    ASSERT_EQ(plan.stages.size(), 3U);
    ASSERT_EQ(plan.stages.back().tasks.size(), 4U);
    for (const auto &task : plan.stages.back().tasks) {
        ASSERT_EQ(task.inputs.size(), 2U);
        for (const auto &read : task.inputs) {
            ASSERT_TRUE(read.producer && read.shuffle);
            EXPECT_EQ(read.producer->partition, task.id);
            EXPECT_EQ(read.shuffle->map_end, 2U);
        }
    }
    auto wrong = plan;
    auto &right = wrong.stages.at(1);
    right.exchanges.front().key_fields = {28};
    for (auto &task : right.tasks) task.output_ports.front().key_fields = {28};
    EXPECT_THROW(validate_plan(wrong), std::exception);
    expect_result(plan, matches);
}

TEST_F(FragmentRead, BroadcastSharesTheCompleteRightInputAcrossProbeTasks) {
    const auto tables = join_inputs();
    const auto plan = compile(joined(tables), tables, JoinStrategy::BroadcastRight);
    ASSERT_EQ(plan.stages.size(), 2U);
    EXPECT_EQ(plan.stages.front().exchanges.at(0).kind, ExchangeKind::Broadcast);
    ASSERT_EQ(plan.stages.back().tasks.size(), 2U);
    for (const auto &task : plan.stages.back().tasks) {
        ASSERT_EQ(task.input_ports.size(), 2U);
        EXPECT_EQ(task.input_ports[0].kind, PartitionReadKind::Source);
        EXPECT_EQ(task.input_ports[1].kind, PartitionReadKind::Broadcast);
        EXPECT_EQ(task.input_ports[1].port, 2U);
        ASSERT_TRUE(task.inputs.at(1).shuffle);
        EXPECT_EQ(task.inputs.at(1).shuffle->map_end, 2U);
    }
    expect_result(plan, matches);
}

NativeQuery grouped_join(const TableCatalog &tables, bool by_customer = false) {
    auto query = test::join_query_fixture(tables, "orders", "customers");
    auto &block = query.native_blocks.front();
    const auto key = by_customer ? test::query_column(query, 1, "k") : test::query_column(query, 2, "v");
    const auto amount = test::query_column(query, 1, "v");
    const LogicalType total{LogicalTypeId::Decimal, 38, 0};
    block.aggregation = true;
    block.groups = {key};
    block.aggregates = {{"sum", total, {amount}}};
    test::query_outputs(query, {{by_customer ? "customer" : "region", key},
        {"total", test::aggregate_reference(total, 1)}});
    return query;
}

TEST_F(FragmentRead, SingleBlockRepartitionsJoinByRegion) {
    auto tables = join_inputs();
    tables.at("customers").files.push_back(input("c3", "(2,10)"));
    const auto query = grouped_join(tables);
    ASSERT_EQ(query.native_blocks.size(), 1U);
    const auto plan = compile(query, tables);
    ASSERT_EQ(plan.stages.size(), 4U);
    const auto &join = plan.stages[2];
    const auto &group = plan.stages.back();
    EXPECT_EQ(join.native_fragment->partitioning.scope, NativePartitionScope::HashJoin);
    EXPECT_EQ(group.native_fragment->partitioning.scope, NativePartitionScope::HashAggregate);
    ASSERT_EQ(join.exchanges.size(), 1U);
    ASSERT_EQ(group.native_fragment->partitioning.keys.size(), 1U);
    EXPECT_EQ(join.exchanges.front().single_key(), group.native_fragment->partitioning.keys.front().field);
    EXPECT_EQ(stage_output_schema(join), group.native_fragment->sources.at(0).schema);
    EXPECT_EQ(stage_output_schema(group), scalar_storage_schema(query.native_blocks.front().output_schema));
    expect_result(plan, "SELECT * FROM (VALUES (10,27),(20,3)) t(region,total)");
}

TEST_F(FragmentRead, JoinRepartitionsByRegionBeforeGrouping) {
    auto tables = join_inputs();
    tables.at("customers").files.push_back(input("c3", "(2,10)"));
    auto query = joined(tables);
    // The second local input is global source 3. The consumer needs its
    // own free port even when relation IDs are not dense.
    query.relational->relations.at(1).id = 3;
    query.native_blocks.front().inputs.at(1).source = 3;
    auto outer = test::scan_query_fixture("derived", TableDefinition({}, query.native_blocks.front().output_schema));
    const auto region = test::query_column(outer, 1, "region");
    const auto amount = test::query_column(outer, 1, "amount");
    const LogicalType total{LogicalTypeId::Decimal, 38, 0};
    auto &group = outer.native_blocks.front();
    group.inputs.front().source = 0;
    group.inputs.front().query = 1;
    group.aggregation = true;
    group.groups = {region};
    group.aggregates = {{"sum", total, {amount}}};
    test::query_outputs(outer, {{"region", region}, {"total", test::aggregate_reference(total, 1)}});
    query.native_blocks.push_back(group);
    query.native_root = 2;

    const auto plan = compile(query, tables);
    ASSERT_EQ(plan.stages.size(), 4U);
    EXPECT_EQ(plan.stages[2].exchanges.at(0).single_key(), 2U);
    const auto port = plan.stages.back().native_fragment->sources.at(0).port;
    EXPECT_NE(port, 1U);
    EXPECT_NE(port, 3U);
    for (const auto &task : plan.stages.back().tasks) {
        ASSERT_TRUE(task.inputs.at(0).shuffle);
        EXPECT_EQ(task.inputs.front().shuffle->map_end, 4U);
    }
    expect_result(plan, "SELECT * FROM (VALUES (10,27),(20,3)) t(region,total)");
}

TEST_F(FragmentRead, HashJoinKeepsCustomerGroupsInTheJoinFragment) {
    const auto tables = join_inputs();
    const auto plan = compile(grouped_join(tables, true), tables);
    ASSERT_EQ(plan.stages.size(), 3U);
    EXPECT_EQ(plan.stages[0].exchanges.at(0).single_key(), 17U);
    EXPECT_EQ(plan.stages[1].exchanges.at(0).single_key(), 17U);
    const auto &sink = plan.stages.back();
    EXPECT_TRUE(sink.exchanges.empty());
    EXPECT_EQ(sink.native_fragment->partitioning.scope, NativePartitionScope::HashJoinAggregate);
    expect_result(plan, "SELECT * FROM (VALUES (1,24),(2,3)) t(customer,total)");
}

TEST_F(FragmentRead, BroadcastDoesNotProveCustomerGroupsAreComplete) {
    const auto tables = join_inputs();
    const auto plan = compile(grouped_join(tables, true), tables, JoinStrategy::BroadcastRight);
    ASSERT_EQ(plan.stages.size(), 3U);
    EXPECT_EQ(plan.stages[0].exchanges.at(0).kind, ExchangeKind::Broadcast);
    EXPECT_EQ(plan.stages[1].native_fragment->partitioning.scope, NativePartitionScope::MapPipeline);
    EXPECT_EQ(plan.stages[1].exchanges.at(0).kind, ExchangeKind::Hash);
    EXPECT_EQ(plan.stages[2].native_fragment->partitioning.scope, NativePartitionScope::HashAggregate);
    expect_result(plan, "SELECT * FROM (VALUES (1,24),(2,3)) t(customer,total)");
}

TEST_F(FragmentRead, CompleteJoinAndRegionGroupingRemainOneFragment) {
    const TableCatalog tables{
        {"orders", TableDefinition({input("o", "(1,5),(2,3),(1,7),(NULL,8)")}, schema)},
        {"customers", TableDefinition({input("c", "(1,10),(2,20),(1,10),(NULL,9),(2,10)")}, schema)}};
    const auto plan = compile(grouped_join(tables), tables);
    ASSERT_EQ(plan.stages.size(), 1U);
    EXPECT_TRUE(plan.stages.front().exchanges.empty());
    EXPECT_EQ(plan.stages.front().tasks.size(), 1U);
    expect_result(plan, "SELECT * FROM (VALUES (10,27),(20,3)) t(region,total)");
}

TEST_F(FragmentRead, RegroupingPreservesFilterHavingAndNullKeys) {
    auto tables = join_inputs();
    // Customer 2 contributes to NULL unless WHERE is applied. Customer 3
    // contributes a singleton region unless HAVING is applied after grouping.
    tables.at("orders").files.push_back(input("o3", "(3,9)"));
    tables.at("customers").files.push_back(input("c3", "(1,NULL),(2,NULL),(3,30)"));
    auto query = grouped_join(tables);
    auto &block = query.native_blocks.front();
    const auto amount = test::query_column(query, 1, "v");
    const LogicalType count{LogicalTypeId::BigInt};
    block.filter = comparison_expression(">", amount, integer_expression(3));
    block.aggregates.push_back({"count_star", count, {}});
    const auto rows = test::aggregate_reference(count, 2, false);
    block.having = comparison_expression(">", rows, integer_expression(1));
    const auto region = block.groups.at(0);
    const auto total = block.projections.at(1).expression;
    test::query_outputs(query, {{"n", rows}, {"total", total}, {"region", region}, {"again", total}});
    const auto plan = compile(query, tables);
    ASSERT_EQ(plan.stages.size(), 4U);
    EXPECT_EQ(stage_output_schema(plan.stages.back()), scalar_storage_schema(block.output_schema));
    expect_result(plan, "SELECT * FROM (VALUES (4,24,10,24),(2,12,NULL,12)) t(n,total,region,again)");
}

TEST_F(FragmentRead, DistributedGlobalJoinAggregateRequiresACompleteInput) {
    const auto tables = join_inputs();
    auto query = grouped_join(tables);
    auto &block = query.native_blocks.front();
    block.groups.clear();
    test::query_outputs(query, {block.projections.at(1)});
    validate_native_query(query);
    try {
        compile(query, tables);
        FAIL() << "global aggregate incorrectly accepted as a grouped consumer";
    } catch (const std::invalid_argument &error) {
        EXPECT_NE(std::string(error.what()).find("routable grouping key"), std::string::npos);
    }
}
TEST_F(FragmentRead, MissingSharedBuildRecomputesOnlyTheLostProducer) {
    const auto tables = join_inputs();
    const auto plan = compile(joined(tables), tables, JoinStrategy::BroadcastRight);
    expect_result(plan, matches, true);
}

TEST_F(FragmentRead, CancellationBeforeDispatchDoesNotPublishResults) {
    const auto tables = join_inputs();
    const auto plan = compile(joined(tables), tables);
    WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker");
    worker.start();
    const auto job = root / "job";
    test::RegisteredCoordinator coordinator(job, {worker.endpoint()});
    ASSERT_TRUE(coordinator.request_cancel());
    EXPECT_THROW(coordinator.execute(plan), Cancelled);
    EXPECT_TRUE(coordinator.attempts().empty());
    EXPECT_FALSE(fs::exists(job / "result.parquet"));
}

// Selected manifests are synthetic planning evidence only. The revised plan
// still has to execute from the real source files through the coordinator.
Materialization selected(const ExecutionPlanSnapshot &base, uint32_t stage) {
    Materialization source;
    source.generation = 1;
    std::vector<ResultManifest> manifests;
    for (const auto &task : base.plan().stages.at(stage).tasks) {
        ResultManifest manifest{{base.query(), stage, task.id, 0}, {}};
        for (uint32_t bucket = 0; bucket < task.output_ports.front().buckets; ++bucket) {
            const auto path = "/blocks/" + remote_task_key(manifest.identity) + "/" + output_file_name(0, bucket);
            manifest.outputs.push_back({bucket, path, 1, 10, 0});
        }
        source.blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));
        manifests.push_back(std::move(manifest));
    }
    source.statistics = summarize_stage(base.plan(), base.query(), base.sha256(), stage, manifests);
    return source;
}

TEST_F(FragmentRead, CoalescedJoinAlignsCompleteIntervalsAndRejectsStaleEvidence) {
    const auto tables = join_inputs();
    const auto plan = compile(joined(tables), tables);
    const auto base = make_plan_snapshot(plan, "join-read");
    const auto left = selected(*base, 0);
    auto right = selected(*base, 1);
    const auto revise = [&](const std::vector<uint32_t> &boundaries) {
        return coalesce_shuffle_reads_to_boundaries(base, plan.result_stage, left, boundaries, {}, &right);
    };
    const auto candidate = revise({0, 2, 4});
    ASSERT_TRUE(candidate && candidate->snapshot);
    const auto &revised = candidate->snapshot->plan();
    const auto &sink = revised.stages.back();
    ASSERT_EQ(sink.tasks.size(), 2U);
    ASSERT_EQ(sink.shuffle_reads.size(), 1U);
    EXPECT_EQ(sink.shuffle_reads.front().boundaries, (std::vector<uint32_t>{0, 2, 4}));
    EXPECT_THROW(revise({0, 2, 3}), std::exception);
    right.statistics.plan_sha256 = std::string(64, '0');
    EXPECT_THROW(revise({0, 2, 4}), std::exception);
    EXPECT_EQ(base->plan().stages.back().tasks.size(), 4U);
    expect_result(revised, matches);
}

TEST_F(FragmentRead, OnlineJoinCoalescesBothReadersOnlyAfterMapSelection) {
    const auto tables = join_inputs();
    const auto plan = compile(joined(tables), tables);
    ASSERT_EQ(plan.stages.size(), 3u);
    ASSERT_EQ(plan.stages.back().tasks.size(), 4u);
    ASSERT_EQ(plan.stages.back().shuffle_reads.size(), 1u);
    for (bool enabled : {false, true}) {
        SCOPED_TRACE(enabled);
        NetworkOptions options;
        options.aqe_enabled = enabled;
        // Both tiny inputs together fit below the minimum even at maximum parallelism.
        options.aqe_rules.coalesce_min_bytes = 1024 * 1024;
        ReadTrace trace;
        ASSERT_NO_FATAL_FAILURE(expect_result(plan, matches, false, &trace, options));
        for (uint32_t stage : {0u, 1u})
            trace.expect_complete(plan.stages.at(stage), enabled ? 8 : 2);
        if (enabled) trace.expect_tasks(plan.result_stage, {0});
        else trace.expect_tasks(plan.result_stage, {0, 1, 2, 3});
    }
}

NativeQuery shared_join(const TableDefinition &table, bool different_keys = false) {
    auto query = test::scan_query_fixture("events", table);
    auto &definition = query.native_blocks.front();
    definition.materialized = true;
    definition.parent = 2;
    definition.filter = comparison_expression(">", test::query_column(query, 1, "v"), integer_expression(0));
    const auto &columns = definition.output_schema;
    const auto left = bind_column(1, "l", columns, "k");
    const auto right = bind_column(2, "r", columns, different_keys ? "v" : "k");
    NativeQueryBlock join;
    join.inputs = {{0, 1, "l", columns}, {0, 1, "r", columns}};
    join.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}, {2, 0, 0, NativeJoinKind::Inner, {}},
        {0, 1, 2, NativeJoinKind::Inner, test::join_key_fixture(left, right)}};
    join.join_root = 3;
    join.projections = {{"a", bind_column(1, "l", columns, "v")}, {"b", bind_column(2, "r", columns, "v")}};
    join.output_schema = {{1, "a", {}, true}, {2, "b", {}, true}};
    query.native_blocks.push_back(std::move(join));
    query.native_root = 2;
    return query;
}

const std::string shared_pairs = "SELECT * FROM (VALUES "
    "(5,5),(5,5),(5,5),(5,5),(5,7),(5,7),(7,5),(7,5),(7,7),"
    "(3,3),(3,4),(4,3),(4,4),(9,9)) t(a,b)";

TEST_F(FragmentRead, SharedJoinUsesOneHashOutputWithTwoCompleteReads) {
    const TableDefinition table({input("a", "(1,5),(1,5),(2,3),(NULL,7),(4,-1)"),
        input("b", "(1,7),(2,4),(NULL,8),(4,9)")}, schema);
    const auto plan = compile(shared_join(table), {{"events", table}});
    ASSERT_EQ(plan.stages.size(), 2U);
    const auto &producer = plan.stages.front();
    ASSERT_EQ(producer.tasks.size(), 2U);
    ASSERT_EQ(producer.exchanges.size(), 1U);
    EXPECT_EQ(producer.exchanges.front().kind, ExchangeKind::Hash);
    const auto &join = plan.stages.back();
    ASSERT_EQ(join.tasks.size(), 4U);
    for (const auto &task : join.tasks) {
        ASSERT_EQ(task.input_ports.size(), 2U);
        EXPECT_NE(task.input_ports[0].port, task.input_ports[1].port);
        EXPECT_NE(task.input_ports[0].inputs, task.input_ports[1].inputs);
        for (const auto &port : task.input_ports) {
            EXPECT_EQ(port.exchange, producer.exchanges.front().id);
            ASSERT_EQ(port.inputs.size(), 1U);
            const auto &input = task.inputs.at(port.inputs.front());
            ASSERT_TRUE(input.producer && input.shuffle);
            EXPECT_EQ(input.producer->stage_id, producer.id);
            EXPECT_EQ(input.producer->partition, task.id);
            EXPECT_EQ(input.shuffle->map_begin, 0U);
            EXPECT_EQ(input.shuffle->map_end, 2U);
            EXPECT_EQ(input.shuffle->bucket_end, task.id + 1);
        }
    }
    auto incomplete = plan;
    --incomplete.stages.back().tasks.front().inputs.at(1).shuffle->map_end;
    EXPECT_THROW(validate_plan(incomplete), std::exception);
    ASSERT_EQ(join.shuffle_reads.size(), 1u);
    ASSERT_EQ(join.shuffle_reads.front().inputs.size(), 2u);
    ReadTrace trace;
    ASSERT_NO_FATAL_FAILURE(expect_result(plan, shared_pairs, false, &trace));
    trace.expect_complete(producer, 8);
    trace.expect_tasks(join.id, {0});
}

TEST_F(FragmentRead, SingleTaskKeepsBothReadersInsideDuckDB) {
    const TableDefinition table({input("all", "(1,5),(1,5),(2,3),(NULL,7),(4,-1),(1,7),(2,4),(NULL,8),(4,9)")}, schema);
    const auto plan = compile(shared_join(table), {{"events", table}});
    ASSERT_EQ(plan.stages.size(), 1U);
    EXPECT_TRUE(plan.stages.front().exchanges.empty());
    EXPECT_EQ(plan.stages.front().tasks.at(0).inputs.size(), 1U);
    expect_result(plan, shared_pairs);
}

TEST_F(FragmentRead, SharedJoinRejectsReusingBucketsForAnotherField) {
    const TableDefinition table({root / "a", root / "b"}, schema);
    const auto query = shared_join(table, true);
    validate_native_query(query);
    try {
        compile(query, {{"events", table}});
        FAIL() << "shared producer routed both sides on different fields";
    } catch (const std::invalid_argument &error) {
        EXPECT_NE(std::string(error.what()).find("compatible hash keys"), std::string::npos);
    }
}

NativeQuery shared_union(const TableDefinition &table) {
    auto query = test::scan_query_fixture("events", table);
    auto &blocks = query.native_blocks;
    blocks.front().materialized = true;
    blocks.front().parent = 4;
    const auto columns = blocks.front().output_schema;
    for (const auto &predicate : {"<=", ">="}) {
        NativeQueryBlock branch;
        branch.inputs = {{0, 1, "s", columns}};
        branch.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}};
        branch.join_root = 1;
        const auto k = bind_column(1, "s", columns, "k");
        branch.filter = comparison_expression(predicate, k, integer_expression(2));
        branch.projections = {{"k", k}, {"v", bind_column(1, "s", columns, "v")}};
        branch.output_schema = columns;
        blocks.push_back(std::move(branch));
    }
    NativeQueryBlock root;
    root.kind = NativeQueryKind::UnionAll;
    root.left = 2;
    root.right = 3;
    root.output_schema = columns;
    blocks.push_back(std::move(root));
    query.native_root = 4;
    return query;
}

TEST_F(FragmentRead, OverlappingUnionReadersShareOneProducerPerPartition) {
    const TableDefinition table({input("a", "(1,5),(2,7),(NULL,1)"), input("b", "(2,7),(3,NULL)")}, schema);
    const auto plan = compile(shared_union(table), {{"events", table}});
    ASSERT_EQ(plan.stages.size(), 1U);
    const auto &stage = plan.stages.front();
    EXPECT_TRUE(stage.exchanges.empty());
    ASSERT_EQ(stage.tasks.size(), 2U);
    for (const auto &task : stage.tasks) EXPECT_EQ(task.inputs.size(), 1U);
    const auto &fragment = stage.native_fragment.value();
    ASSERT_TRUE(is_native_region(fragment));
    auto region = decode_native_region(fragment);
    ASSERT_EQ(region.nodes.size(), 2U);
    EXPECT_TRUE(region.nodes.front().shared);
    const auto &reads = region.nodes.back().inputs;
    ASSERT_EQ(reads.size(), 2U);
    EXPECT_EQ(reads[0].node, 1U);
    EXPECT_EQ(reads[1].node, 1U);
    EXPECT_NE(reads[0].port, reads[1].port);
    region.nodes.front().shared = false;
    try {
        make_native_region_base(region, fragment.sources);
        FAIL() << "accepted two internal reads without a shared owner";
    } catch (const std::runtime_error &error) {
        EXPECT_NE(std::string(error.what()).find("without native sharing"), std::string::npos);
    }
    expect_result(plan, "SELECT * FROM (VALUES (1,5),(2,7),(2,7),(2,7),(2,7),(3,NULL)) t(k,v)");
}

TEST_F(FragmentRead, SharedReaderWithLimitCannotBecomeAPartitionLocalUnion) {
    const TableDefinition table({root / "a", root / "b"}, schema);
    auto query = shared_union(table);
    auto &branch = query.native_blocks[1];
    branch.has_slice = true;
    branch.limit = 1;
    validate_native_query(query);
    EXPECT_THROW(compile(query, {{"events", table}}), std::invalid_argument);
}

TEST_F(FragmentRead, LostSharedJoinBlockRepairsOnceForBothPorts) {
    const TableDefinition table({input("a", "(1,5),(1,5),(2,3),(NULL,7),(4,-1)"),
        input("b", "(1,7),(2,4),(NULL,8),(4,9)")}, schema);
    const auto plan = compile(shared_join(table), {{"events", table}});
    ASSERT_EQ(plan.stages.size(), 2U);
    ReadTrace trace;
    ASSERT_NO_FATAL_FAILURE(expect_result(plan, shared_pairs, true, &trace));
    // Both attempts use the already installed four-bucket interval. Only
    // map zero changes identity, and a new snapshot binds the full interval.
    std::vector<RemoteAttempt> readers;
    for (const auto &attempt : trace.attempts)
        if (attempt.identity.stage_id == plan.result_stage) readers.push_back(attempt);
    ASSERT_EQ(readers.size(), 2u);
    for (uint32_t round = 0; round < 2; ++round) {
        EXPECT_EQ(readers[round].identity.task_id, 0u);
        EXPECT_EQ(readers[round].identity.attempt_id, round);
        EXPECT_EQ(readers[round].stage_round, round + 1);
    }
    EXPECT_EQ(readers.front().state, "fetch_failed");
    EXPECT_EQ(readers.back().state, "selected");
    const auto reads = trace.reads(0, 8);
    ASSERT_EQ(reads.size(), 2u);
    const auto &before = trace.pages.front().snapshot;
    const auto &after = trace.pages.back().snapshot;
    ASSERT_NE(before, after);
    EXPECT_EQ(reads.at(before), ReadTrace::blocks(plan.stages.front()));
    EXPECT_EQ(reads.at(after), ReadTrace::blocks(plan.stages.front(), 1));
}

TEST_F(FragmentRead, CancelDuringSharedJoinReadFencesPublicationAndDrainsAttempts) {
    const TableDefinition table({input("a", "(1,5),(2,5)"), input("b", "(1,7),(2,4)")}, schema);
    const auto plan = compile(shared_join(table), {{"events", table}});
    ASSERT_EQ(plan.stages.size(), 2u);
    const auto job = root / "job";
    WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker");
    worker.start();
    std::atomic<bool> requested{false};
    bool accepted = false;
    ShuffleMetadataPage observed;
    {
        // Only the first metadata RPC cancels. Its Worker is already running
        // and cannot finish reading the bucket before this reply returns.
        auto cancel_read = [&](NetworkCoordinator &owner, const ShuffleMetadataPage &page) {
            if (requested.exchange(true)) return;
            observed = page;
            accepted = owner.request_cancel();
        };
        test::RegisteredCoordinator coordinator(job, {worker.endpoint()}, {}, {}, cancel_read);
        EXPECT_THROW(coordinator.execute(plan), Cancelled);
        ASSERT_TRUE(requested.load());
        EXPECT_FALSE(fs::exists(job / "result.parquet"));
        EXPECT_FALSE(fs::exists(job / "result.tmp.parquet"));

        // Coordinator exit may only have initiated remote cleanup. Require
        // the Worker to confirm closure before checking the payloads.
        NetworkClient client(worker.endpoint(), 1000);
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!client.close_query(worker.incarnation(), coordinator.query_id())) {
            ASSERT_LT(std::chrono::steady_clock::now(), deadline) << "shared readers did not drain";
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        EXPECT_TRUE(worker.inventory_value().active_attempts.empty());
        const auto tasks = root / "worker" / "tmp" / ("session-" + worker.incarnation()) / "tasks";
        std::set<uint32_t> producers;
        for (const auto &attempt : coordinator.attempts()) {
            const auto &id = attempt.identity;
            EXPECT_EQ(id.attempt_id, 0u) << "cancellation must not trigger a repair";
            if (id.stage_id == 0) producers.insert(id.task_id);
            EXPECT_FALSE(fs::exists(tasks / remote_task_key(id)));
        }
        EXPECT_EQ(producers.size(), plan.stages[0].tasks.size());
    } // The metadata host has joined all callbacks before reading their observations.
    ASSERT_TRUE(accepted);
    // The first request covers the coalesced reader, including empty buckets.
    ASSERT_EQ(observed.total, 8u);
    ASSERT_EQ(observed.blocks.size(), observed.total);
    EXPECT_FALSE(observed.snapshot.empty());
    std::set<ReadTrace::Block> actual;
    for (const auto &block : observed.blocks) {
        EXPECT_EQ(block.identity.producer.stage_id, 0u);
        EXPECT_EQ(block.identity.snapshot, observed.snapshot);
        actual.emplace(block.identity.producer.task_id, block.identity.producer.attempt_id,
            block.identity.port, block.identity.bucket);
    }
    EXPECT_EQ(actual, ReadTrace::blocks(plan.stages.front()));
}

// Drive the selection boundary with synthetic receipts. The port layout,
// ranges and exchange identity all come from the compiled shared join.
void expect_shared_repair(const std::shared_ptr<const ExecutionPlanSnapshot> &base,
        const fs::path &root, bool coalesce) {
    const auto receipts = selected(*base, 0);
    ASSERT_EQ(receipts.blocks.producers.size(), 2u);
    StageOutputTracker outputs(base, base->query(), base->sha256(), root);
    for (const auto &receipt : receipts.blocks.producers)
        outputs.register_selected(test::selected_output(*receipt));
    outputs.commit(0, 1);
    std::optional<AdaptiveResultPlan> revision;
    if (coalesce) {
        const auto source = outputs.materialization_snapshot(0);
        ASSERT_TRUE(source);
        revision = coalesce_shuffle_reads(base->plan(), base->plan().result_stage, *source);
        ASSERT_TRUE(revision);
        outputs.replace_unstarted_tasks(revision->plan, revision->revised_stages);
        EXPECT_EQ(outputs.materialization_snapshot(0), source);
        EXPECT_EQ(outputs.missing(base->plan().result_stage), std::vector<uint32_t>{0});
    }
    const auto &plan = revision ? revision->plan : base->plan();
    const auto &task = plan.stages.at(plan.result_stage).tasks.at(0);
    ASSERT_EQ(task.inputs.size(), 2u);
    const PlanShuffleDomains domains(plan);
    ShuffleMetadataRegistry metadata;
    auto publish = [&](uint32_t slot) {
        const auto inputs = outputs.inputs(plan.result_stage);
        metadata.track(inputs);
        return metadata.publish(base->query(), domains.check(task.inputs.at(slot)), inputs);
    };
    auto left = publish(0);
    auto right = publish(1);
    ASSERT_EQ(left, right);
    const auto domain = left->domain;
    RemoteTask reader;
    reader.spec.identity = {base->query(), plan.result_stage, task.id, 0};
    reader.files.resize(task.inputs.size());
    for (uint32_t slot = 0; slot < task.inputs.size(); ++slot) {
        const auto &input = task.inputs[slot];
        const auto &range = input.shuffle.value();
        reader.shuffle_reads.push_back({slot, {"127.0.0.1", 9001}, left->token, domain.stage, domain.port,
            domain.exchange, range.map_begin, range.map_end, input.producer->partition, range.bucket_end});
    }
    const ShuffleMetadataRequest request{base->query(), reader.shuffle_reads[0]};
    const auto original = metadata.page(request);
    ASSERT_EQ(original.blocks.size(), coalesce ? 8u : 2u);
    // Lose map zero in the last bucket, not necessarily the interval start.
    const auto index = original.blocks.size() - 2;
    const auto &lost = original.blocks[index].identity;
    ASSERT_EQ(lost.bucket, coalesce ? 3u : 0u);
    const auto &old = *receipts.blocks.producers.front();
    ASSERT_EQ(lost.producer, old.identity);
    ASSERT_EQ(metadata.check_output(lost), ShuffleOutputState::Selected);
    const auto first = outputs.input_lost(reader, 0, lost);
    ASSERT_TRUE(first && first->identity == old.identity);
    ASSERT_TRUE(outputs.invalidate(old.identity));
    const auto duplicate = outputs.input_lost(reader, 1, lost);
    ASSERT_TRUE(duplicate);
    EXPECT_EQ(duplicate->stage, 0u);
    EXPECT_FALSE(duplicate->identity);
    EXPECT_EQ(outputs.missing(0), (std::vector<uint32_t>{0}));
    EXPECT_EQ(metadata.check_output(lost), ShuffleOutputState::Revoked);

    auto replacement = old;
    ++replacement.identity.attempt_id;
    for (auto &file : replacement.outputs)
        file.path = fs::path("/blocks") / remote_task_key(replacement.identity) /
            output_file_name(file.port, file.partition);
    outputs.register_selected(test::selected_output(replacement));
    outputs.commit(0, 2);
    const auto repaired = publish(0);
    ASSERT_NE(repaired->token, left->token);
    ASSERT_EQ(publish(1), repaired);
    const auto committed = outputs.materialization_snapshot(0);
    ASSERT_TRUE(committed);
    EXPECT_EQ(committed->generation, 2u);
    try {
        outputs.register_selected(test::selected_output(old));
        FAIL() << "accepted a late success for an invalidated map";
    } catch (const std::invalid_argument &error) {
        EXPECT_NE(std::string(error.what()).find("stale or invalidated attempt"), std::string::npos);
    }
    EXPECT_FALSE(outputs.invalidate(old.identity));
    for (const auto &read : reader.shuffle_reads) EXPECT_FALSE(outputs.input_lost(reader, read.input, lost));
    EXPECT_EQ(outputs.materialization_snapshot(0), committed);
    EXPECT_EQ(repaired->selected.at(1), left->selected.at(1));
    auto current = request;
    current.read.snapshot = repaired->token;
    const auto fresh = metadata.page(current);
    ASSERT_EQ(fresh.blocks.size(), original.blocks.size());
    for (size_t i = 0; i < fresh.blocks.size(); ++i) {
        const auto &previous = original.blocks[i].identity;
        const auto &current_block = fresh.blocks[i].identity;
        EXPECT_EQ(current_block.bucket, previous.bucket);
        EXPECT_EQ(current_block.producer, previous.producer == old.identity ? replacement.identity : previous.producer);
        EXPECT_EQ(metadata.check_output(current_block), ShuffleOutputState::Selected);
    }

    // An old reader retains its immutable page, never a route to the new attempt.
    left.reset();
    EXPECT_EQ(metadata.page({base->query(), reader.shuffle_reads[1]}).blocks.at(index).identity.producer, old.identity);
    EXPECT_EQ(metadata.check_output(lost), ShuffleOutputState::Revoked);
    right.reset();
    EXPECT_THROW(metadata.page(request), std::invalid_argument);
    EXPECT_EQ(metadata.check_output(lost), ShuffleOutputState::Unknown);
    EXPECT_EQ(metadata.page(current).blocks.at(index).identity.producer, replacement.identity);
}

TEST_F(FragmentRead, LateSharedAttemptCannotReplaceOrRevokeTheRepairedMap) {
    const TableDefinition table({root / "a", root / "b"}, schema);
    expect_shared_repair(make_plan_snapshot(compile(shared_join(table), {{"events", table}}), "shared-repair"),
        root, false);
}

TEST_F(FragmentRead, LateLossInLastCoalescedBucketCannotRevokeTheNewMap) {
    const TableDefinition table({root / "a", root / "b"}, schema);
    expect_shared_repair(make_plan_snapshot(compile(shared_join(table), {{"events", table}}), "merged-repair"),
        root, true);
}

TEST_F(FragmentRead, SharedJoinCanRegroupOnASeparatePort) {
    const TableDefinition table({input("a", "(1,5),(2,5)"), input("b", "(1,7),(2,4)")}, schema);
    auto query = shared_join(table);
    auto &join = query.native_blocks.back();
    const auto key = join.projections.front().expression;
    const LogicalType count{LogicalTypeId::BigInt};
    join.aggregation = true;
    join.groups = {key};
    join.aggregates = {{"count_star", count, {}}};
    join.projections = {{"a", key}, {"n", test::aggregate_reference(count, 1, false)}};
    join.output_schema = {{1, "a", {}, true}, {2, "n", count, false}};
    const auto plan = compile(query, {{"events", table}});
    ASSERT_EQ(plan.stages.size(), 3U);
    EXPECT_EQ(plan.stages[0].exchanges.size(), 1U);
    EXPECT_EQ(plan.stages[1].exchanges.size(), 1U);
    const auto port = plan.stages[2].native_fragment->sources.at(0).port;
    for (const auto &reader : plan.stages[1].native_fragment->sources) EXPECT_NE(reader.port, port);
    expect_result(plan, "SELECT * FROM (VALUES (5,4),(7,2),(4,2)) t(a,n)");
}

TEST_F(FragmentRead, EqualSourceNamesDoNotCreateASharedDefinition) {
    const TableDefinition table({input("a", "(1,5)"), input("b", "(1,7)")}, schema);
    const TableCatalog tables{{"events", table}};
    const auto plan = compile(test::join_query_fixture(tables, "events", "events"), tables);
    ASSERT_EQ(plan.stages.size(), 3U);
    const auto &inputs = plan.stages.back().tasks.at(0).inputs;
    ASSERT_TRUE(inputs.at(0).producer && inputs.at(1).producer);
    EXPECT_NE(inputs.at(0).producer->stage_id, inputs.at(1).producer->stage_id);
    expect_result(plan, "SELECT * FROM (VALUES (1,5),(1,5),(1,7),(1,7)) t(k,v)");
}

// Same materialized definition, two blocking consumers. Both predicates
// include v=5, so equal output rows must survive the final UNION ALL.
NativeQuery grouped_union_query(const TableDefinition &table, bool different_keys = false) {
    auto query = shared_union(table);
    const auto &columns = query.native_blocks.front().output_schema;
    const LogicalType count{LogicalTypeId::BigInt};
    const LogicalSchema result{{1, "k", {}, true}, {2, "n", count, false}};
    for (size_t index : {1u, 2u}) {
        auto &branch = query.native_blocks[index];
        const auto value = bind_column(1, "s", columns, "v");
        const auto key = bind_column(1, "s", columns, different_keys && index == 2 ? "v" : "k");
        branch.filter = comparison_expression(index == 1 ? "<=" : ">=", value, integer_expression(5));
        branch.aggregation = true;
        branch.groups = {key};
        branch.aggregates = {{"count_star", count, {}}};
        branch.projections = {{"k", key}, {"n", test::aggregate_reference(count, 1, false)}};
        branch.output_schema = result;
    }
    query.native_blocks.back().output_schema = result;
    return query;
}

const std::string grouped_bag = "SELECT * FROM (VALUES (1,2),(2,2),(NULL,1),(1,2),(2,3),(NULL,1)) t(k,n)";

TEST_F(FragmentRead, IndependentGroupsShareOneHashWriterAndUnionMatchingPartitions) {
    const TableDefinition table({input("a", "(1,5),(1,2),(2,7),(NULL,4),(3,NULL)"),
        input("b", "(1,8),(2,5),(2,5),(NULL,6)")}, schema);
    const auto plan = compile(grouped_union_query(table), {{"events", table}});
    ASSERT_EQ(plan.stages.size(), 4u);
    ASSERT_EQ(plan.result_stage, 3u);
    const auto &writer = plan.stages[0];
    ASSERT_EQ(writer.tasks.size(), 2u);
    ASSERT_EQ(writer.exchanges.size(), 1u);
    const auto &exchange = writer.exchanges.front();
    EXPECT_EQ(exchange.kind, ExchangeKind::Hash);
    EXPECT_EQ(exchange.buckets, 4u);
    for (uint32_t stage : {1u, 2u}) {
        const auto &branch = plan.stages[stage];
        ASSERT_EQ(branch.id, stage);
        EXPECT_TRUE(branch.exchanges.empty());
        ASSERT_EQ(branch.native_fragment.value().partitioning.scope, NativePartitionScope::HashAggregate);
        ASSERT_EQ(branch.tasks.size(), 4u);
        for (const auto &task : branch.tasks) {
            ASSERT_EQ(task.input_ports.size(), 1u);
            EXPECT_EQ(task.input_ports[0].exchange, exchange.id);
            ASSERT_EQ(task.inputs.size(), 1u);
            const auto &source = task.inputs[0];
            ASSERT_TRUE(source.producer && source.shuffle);
            EXPECT_EQ(source.producer->stage_id, writer.id);
            EXPECT_EQ(source.producer->partition, task.id);
            EXPECT_EQ(source.shuffle->map_begin, 0u);
            EXPECT_EQ(source.shuffle->map_end, 2u);
            EXPECT_EQ(source.shuffle->bucket_end, task.id + 1);
        }
    }
    const auto &result = plan.stages.back();
    ASSERT_EQ(result.native_fragment.value().partitioning.scope, NativePartitionScope::UnionLocal);
    ASSERT_EQ(result.tasks.size(), 4u);
    for (const auto &task : result.tasks) {
        ASSERT_EQ(task.input_ports.size(), 2u);
        std::set<uint32_t> parents;
        for (const auto &port : task.input_ports) {
            EXPECT_EQ(port.kind, PartitionReadKind::Narrow);
            ASSERT_EQ(port.inputs.size(), 1u);
            const auto &ref = task.inputs.at(port.inputs.front()).producer.value();
            EXPECT_EQ(ref.task_id, task.id);
            EXPECT_EQ(ref.partition, 0u);
            parents.insert(ref.stage_id);
        }
        EXPECT_EQ(parents, (std::set<uint32_t>{1, 2}));
    }
    auto incomplete = plan;
    --incomplete.stages[2].tasks[0].inputs[0].shuffle->map_end;
    EXPECT_THROW(validate_plan(incomplete), std::exception);
    auto crossed = plan;
    std::swap(crossed.stages[3].tasks[0].inputs[1], crossed.stages[3].tasks[1].inputs[1]);
    EXPECT_THROW(validate_plan(crossed), std::exception);
    // Either branch would shrink on its own. The paired Narrow consumer
    // requires both task domains to stay aligned, even with tiny inputs.
    const auto base = make_plan_snapshot(plan, "paired-readers");
    const auto source = selected(*base, 0);
    for (uint32_t stage : {1u, 2u}) {
        ASSERT_EQ(plan.stages[stage].shuffle_reads.size(), 1u);
        std::string reason;
        EXPECT_FALSE(coalesce_shuffle_reads(base->plan(), stage, source, nullptr, 1024 * 1024, &reason));
        EXPECT_EQ(reason, "unproved-narrow-consumer-domain");
    }
    ReadTrace trace;
    ASSERT_NO_FATAL_FAILURE(expect_result(plan, grouped_bag, false, &trace));
    trace.expect_complete(writer, 2);
    for (uint32_t stage : {1u, 2u, 3u}) trace.expect_tasks(stage, {0, 1, 2, 3});
}

TEST_F(FragmentRead, CompleteGroupedUnionKeepsTheSharedOwnerLocal) {
    const TableDefinition table({input("all", "(1,5),(1,2),(2,7),(NULL,4),(3,NULL),(1,8),(2,5),(2,5),(NULL,6)")},
        schema);
    const auto plan = compile(grouped_union_query(table), {{"events", table}});
    ASSERT_EQ(plan.stages.size(), 1u);
    EXPECT_TRUE(plan.stages.front().exchanges.empty());
    expect_result(plan, grouped_bag);
}

TEST_F(FragmentRead, LostSharedMapFeedsBothIndependentGroupsAfterOneRepair) {
    const TableDefinition table({input("a", "(1,5),(1,2),(2,7),(NULL,4),(3,NULL)"),
        input("b", "(1,8),(2,5),(2,5),(NULL,6)")}, schema);
    const auto plan = compile(grouped_union_query(table), {{"events", table}});
    ASSERT_EQ(plan.stages.size(), 4u);
    expect_result(plan, grouped_bag, true);
}

TEST_F(FragmentRead, IndependentGroupsCannotShareDifferentHashKeys) {
    const TableDefinition table({root / "a", root / "b"}, schema);
    const auto query = grouped_union_query(table, true);
    validate_native_query(query);
    try {
        compile(query, {{"events", table}});
        FAIL() << "accepted one Hash output for unrelated grouping columns";
    } catch (const std::invalid_argument &error) {
        EXPECT_NE(std::string(error.what()).find("compatible hash keys"), std::string::npos);
    }
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
