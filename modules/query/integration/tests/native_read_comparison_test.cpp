#include "gtest_runner.hpp"
#include "file_backed_aqe_fixture.hpp"
#include "fragment_archive_journal.hpp"
#include "read_scope_peer.hpp"
#include "observed_native_read.hpp"
#include "../src/fragment_job_contract.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../../../tests/selected_output_fixture.hpp"
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "lemo/adaptive/materialization.hpp"
#include "lemo/cli/fixed_sources.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/cli/native_read_application.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/cli/query_preparation.hpp"
#include "lemo/client/cluster.hpp"
#include "lemo/common/async_log.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/compilation/adaptive_observer.hpp"
#include "lemo/compilation/adaptive_plan.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/execution/metric/sql_metrics.hpp"
#include "lemo/master/dag_scheduler.hpp"
#include "lemo/master/native_job.hpp"
#include "lemo/master/stage_outputs.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/native_planning/fragment_read.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/protocol/remote_task.hpp"
#include "lemo/protocol/result_wire.hpp"
#include "lemo/protocol/worker_wire.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/query/query_result.hpp"
#include "lemo/rdd/accumulator.hpp"
#include "lemo/scheduler/job_listener.hpp"
#include "lemo/scheduler/native_stage_input.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/transport/value_wire.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/worker/registration.hpp"
#include "lemo/worker/task_execution.hpp"
#include <duckdb.hpp>
#include <grpcpp/grpcpp.h>
#include <algorithm>
#include <any>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iomanip>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace {
using namespace lemo;
namespace fs = std::filesystem;

// The compilation cases do not open files. The execution cases below use
// the same compiler entry points with real, immutable Parquet inputs.
class NativeReadComparison : public testing::Test {
protected:
    const LogicalSchema fields{{17, "k", {LogicalTypeId::BigInt}, true},
                               {28, "v", {LogicalTypeId::BigInt}, true}};
    const StorageSchema expected{{1, "k", {StorageTypeId::BigInt}, true},
                                 {2, "a", {StorageTypeId::BigInt}, true},
                                 {3, "b", {StorageTypeId::BigInt}, true}};
    std::shared_ptr<NativePlanningRuntime> runtime = NativePlanningRuntime::create_native_safe();
    std::shared_ptr<NativeReadPlanningApplication> application = make_native_read_application(runtime);

    NativeQuery projection(const TableDefinition &table) const {
        auto query = test::scan_query_fixture("t", table);
        const auto key = test::query_column(query, 1, "k");
        const auto value = test::query_column(query, 1, "v");
        query.native_blocks.front().filter = comparison_expression(">", value, integer_expression(0));
        test::query_outputs(query, {{"k", key}, {"a", value}, {"b", value}});
        validate_native_query(query);
        return query;
    }

    static NativeQuery grouped(const TableDefinition &table) {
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

    TableDefinition pinned_file(const fs::path &path) const {
        TableDefinition table({path}, fields);
        table.snapshot = SourceSnapshot{"fixed-table", 7, "file:///fixed.metadata.json", 11};
        return table;
    }

    static TableCatalog pin_join(TableCatalog tables) {
        for (auto &[name, table] : tables)
            table.snapshot = SourceSnapshot{name + "-table", 7, "file:///" + name + ".metadata.json", 11};
        return tables;
    }

    static NativeQuery joined(const TableCatalog &tables) {
        auto query = test::join_query_fixture(tables, "orders", "customers");
        test::query_outputs(query, {{"amount", test::query_column(query, 1, "v")},
            {"region", test::query_column(query, 2, "v")}});
        return query;
    }

    enum class GroupBy { Customer, Region };
    static NativeQuery joined_group(const TableCatalog &tables, GroupBy grouping) {
        auto query = test::join_query_fixture(tables, "orders", "customers");
        const bool by_customer = grouping == GroupBy::Customer;
        const auto key = by_customer ? test::query_column(query, 1, "k") : test::query_column(query, 2, "v");
        const auto amount = test::query_column(query, 1, "v");
        const LogicalType total{LogicalTypeId::Decimal, 38, 0};
        auto &block = query.native_blocks.front();
        block.aggregation = true;
        block.groups = {key};
        block.aggregates = {{"sum", total, {amount}, false, {}}};
        test::query_outputs(query, {{by_customer ? "customer" : "region", key},
            {"total", test::aggregate_reference(total, 1)}});
        return query;
    }

    CompiledQuery grouped_join_job(const TableCatalog &tables, GroupBy grouping, JoinStrategy strategy,
            uint32_t buckets = 4, bool reuse = true) const {
        NativePlanningOptions options;
        options.reuse_hash_partitioning = reuse;
        options.join_strategy = strategy;
        options.source_small_file_packing = false;
        return application->compile_fragment_job(joined_group(tables, grouping), tables, buckets, [] {}, false, options);
    }

    CompiledQuery join_job(const TableCatalog &tables, JoinStrategy strategy, uint32_t buckets = 4) const {
        NativePlanningOptions options;
        options.join_strategy = strategy;
        options.source_small_file_packing = false;
        return application->compile_fragment_job(joined(tables), tables, buckets, [] {}, false, options);
    }

    CompiledQuery fragment_job(const TableDefinition &table, bool counter = false) const {
        return application->compile_fragment_job(projection(table), {{"t", table}}, 4, [] {}, counter);
    }

    enum class JoinRead { Fixed, AdaptiveUnmerged, Coalesced };

    NativeReadCompilationResult production(const NativeQuery &query, const TableCatalog &fixed,
            JoinStrategy strategy = JoinStrategy::Auto, std::optional<JoinRead> mode = {},
            NativePlanningOptions options = {}, uint32_t partitions = 4) const {
        options.join_strategy = strategy;
        const bool adaptive = mode && *mode != JoinRead::Fixed;
        if (mode) {
            // Keep two whole-file maps per side in all three controls.
            options.source_small_file_packing = false;
            options.auto_broadcast = false;
            options.adaptive_broadcast = false;
            options.adaptive_skew = false;
        }
        const auto prepared = native_preparation_detail::prepare_standard_read(partitions, options, adaptive, mode == JoinRead::Coalesced, false);
        if (mode) {
            prepared.conf->set_conf_string("spark.sql.adaptive.localShuffleReader.enabled", "false");
            prepared.conf->set_conf_string("spark.sql.adaptive.coalescePartitions.parallelismFirst", "false");
            prepared.conf->set_conf_string("spark.sql.adaptive.coalescePartitions.minPartitionSize", "1MB");
            prepared.conf->set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64MB");
            prepared.conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations", "true");
        }
        // Use the same storage boundary as ScopedQueryCompiler, never the
        // output of the fragment compiler or the test's expected schema.
        const auto storage = scalar_storage_schema(query.native_blocks.back().output_schema);
        return application->compile(query, fixed, prepared.conf, prepared.configure,
            prepared.identity, prepared.session, [] {}, storage);
    }

    static StorageSchema result_schema(const ExecutionPlan &plan) {
        const auto result = std::find_if(plan.stages.begin(), plan.stages.end(),
            [&](const PlanStage &stage) { return stage.id == plan.result_stage; });
        if (result == plan.stages.end()) throw std::logic_error("missing read result Stage");
        return stage_output_schema(*result, plan.result_port);
    }

    static void expect_inputs(const ExecutionPlan &plan, const std::multiset<std::string> &files,
            const std::multiset<std::string> &broadcast_files = {}) {
        // The fixture has only whole-file occurrences. Allow the compilers to
        // pack them differently, but check the reads bound to each source port.
        std::multiset<std::string> actual, build;
        size_t empty_inputs = 0;
        for (const auto &stage : plan.stages) {
            const bool broadcast = std::any_of(stage.exchanges.begin(), stage.exchanges.end(),
                [](const auto &exchange) { return exchange.kind == ExchangeKind::Broadcast; });
            for (const auto &task : stage.tasks) for (const auto &port : task.input_ports) {
                if (port.kind != PartitionReadKind::Source) continue;
                for (auto index : port.inputs) {
                    const auto &input = task.inputs.at(index);
                    EXPECT_FALSE(input.producer || input.cache || input.shuffle);
                    EXPECT_FALSE(input.range);
                    if (input.empty) {
                        EXPECT_TRUE(input.uri.empty());
                        ++empty_inputs;
                    } else {
                        actual.insert(input.uri);
                        if (broadcast) build.insert(input.uri);
                    }
                }
            }
        }
        EXPECT_EQ(actual, files);
        EXPECT_EQ(build, broadcast_files);
        EXPECT_EQ(empty_inputs, files.empty() ? 1u : 0u);
    }

    void compare(const TableDefinition &table, const std::multiset<std::string> &files,
            const StorageSchema &slots) const {
        const auto query = projection(table);
        const TableCatalog fixed{{"t", table}};
        const auto full = production(query, fixed);
        const auto direct = compile_fragment_read(query, fixed, *runtime, 4);
        expect_projection(full, direct, files, slots);
    }

    static void expect_projection(const NativeReadCompilationResult &full, const ExecutionPlan &direct,
            const std::multiset<std::string> &files, const StorageSchema &slots) {
        ASSERT_TRUE(full.query.validation);
        ASSERT_TRUE(full.query.result_action_factory);
        ASSERT_NO_THROW(validate_plan(full.query));
        ASSERT_NO_THROW(validate_plan(direct));
        for (const auto &stage : full.query.stages) EXPECT_TRUE(stage.exchanges.empty());
        for (const auto &stage : direct.stages) EXPECT_TRUE(stage.exchanges.empty());
        const auto storage = result_schema(full.query);
        const auto fragment = result_schema(direct);
        ASSERT_EQ(storage.size(), slots.size());
        ASSERT_EQ(fragment, slots);
        ASSERT_EQ(full.result.bindings.size(), slots.size());
        ASSERT_EQ(full.result.columns.size(), slots.size());
        ASSERT_EQ(full.public_schema.fields.size(), slots.size());
        ASSERT_EQ(full.output_expr_ids.size(), slots.size());
        // The branch returns EP only. Its public order comes from the input
        // query, while the production adapter has an explicit slot mapping.
        for (size_t i = 0; i < slots.size(); ++i) {
            SCOPED_TRACE(i);
            const auto &binding = full.result.bindings[i];
            const auto &column = full.result.columns[i];
            const auto &field = full.public_schema.fields[i];
            ASSERT_EQ(binding.target_ordinal, i);
            ASSERT_LT(binding.source_ordinal, storage.size());
            EXPECT_EQ(binding.value, column.value);
            EXPECT_EQ(storage[binding.source_ordinal], fragment[i]);
            EXPECT_EQ(column.name, slots[i].name);
            EXPECT_EQ(field.name, slots[i].name);
            EXPECT_EQ(field.nullable, slots[i].nullable);
            EXPECT_EQ(column.nullable, field.nullable);
            EXPECT_TRUE(field.data_type.EqualsIncludingCollation(decode_duckdb_type(slots[i].type)));
            EXPECT_TRUE(column.type.EqualsIncludingCollation(field.data_type));
        }
        {
            SCOPED_TRACE("production");
            expect_inputs(full.query, files);
        }
        {
            SCOPED_TRACE("fragment");
            expect_inputs(direct, files);
        }
    }
};

TEST_F(NativeReadComparison, FragmentAdmissionUsesRowGroupSplitsAndKeepsTheFixedInput) {
    auto table = pinned_file("/fixed/large.parquet");
    auto &stats = table.file_statistics["/fixed/large.parquet"];
    stats.rows = 4;
    stats.data_bytes = 12;
    table.file_row_groups["/fixed/large.parquet"] = {{0, 2, 6}, {2, 2, 6}};
    const TableCatalog fixed{{"t", table}};
    const auto query = projection(table);
    NativePlanningOptions options;
    options.source_partition_bytes = 10;
    ASSERT_TRUE(application->is_fragment_candidate(query, fixed, 4, options, {}));
    const auto full = production(query, fixed, JoinStrategy::Auto, {}, options);
    const auto job = application->compile_fragment_job(query, fixed, 4, [] {}, false, options);
    const auto check_ranges = [](const ExecutionPlan &plan) {
        ASSERT_EQ(plan.stages.size(), 1u);
        const auto &tasks = plan.stages.front().tasks;
        ASSERT_EQ(tasks.size(), 2u);
        for (size_t i = 0; i < tasks.size(); ++i) {
            ASSERT_EQ(tasks[i].inputs.size(), 1u);
            const auto &input = tasks[i].inputs.front();
            EXPECT_EQ(input.uri, "file:///fixed/large.parquet");
            ASSERT_TRUE(input.range);
            EXPECT_EQ(input.range->begin, 2 * i);
            EXPECT_EQ(input.range->end, 2 * i + 2);
        }
    };
    check_ranges(full.query);
    check_ranges(job);
    options.source_partition_bytes = 12;
    expect_inputs(application->compile_fragment_job(query, fixed, 4, [] {}, false, options),
        {"file:///fixed/large.parquet"});
    options.source_partition_bytes = 10;
    options.source_row_group_splitting = false;
    expect_inputs(application->compile_fragment_job(query, fixed, 4, [] {}, false, options),
        {"file:///fixed/large.parquet"});
}

TEST_F(NativeReadComparison, FragmentAdmissionPreservesPackedFilesInOneTask) {
    auto table = pinned_file("/fixed/a.parquet");
    table.files.emplace_back("/fixed/b.parquet");
    for (const auto &file : table.files) {
        auto &stats = table.file_statistics[file.string()];
        stats.rows = 2;
        stats.data_bytes = 4;
    }
    const auto query = projection(table);
    const TableCatalog fixed{{"t", table}};
    NativePlanningOptions options;
    options.source_partition_bytes = 10;
    options.source_file_open_cost_bytes = 1;
    for (uint32_t parallelism : {1u, 2u}) {
        SCOPED_TRACE(parallelism);
        ASSERT_TRUE(application->is_fragment_candidate(query, fixed, parallelism, options, {}));
        const auto full = production(query, fixed, JoinStrategy::Auto, {}, options, parallelism);
        const auto job = application->compile_fragment_job(query, fixed, parallelism, [] {}, false, options);
        ASSERT_EQ(full.query.stages.size(), 1u);
        ASSERT_EQ(job.stages.size(), 1u);
        const auto &tasks = job.stages.front().tasks;
        ASSERT_EQ(tasks.size(), parallelism);
        ASSERT_EQ(full.query.stages.front().tasks.size(), parallelism);
        for (size_t i = 0; i < tasks.size(); ++i) {
            const auto &reference = full.query.stages.front().tasks[i];
            ASSERT_EQ(tasks[i].inputs.size(), 2u / parallelism);
            ASSERT_EQ(tasks[i].inputs.size(), reference.inputs.size());
            for (size_t j = 0; j < tasks[i].inputs.size(); ++j)
                EXPECT_EQ(tasks[i].inputs[j].uri, reference.inputs[j].uri);
        }
        expect_inputs(job, {"file:///fixed/a.parquet", "file:///fixed/b.parquet"});
    }
}

TEST_F(NativeReadComparison, FragmentAdmissionNeverDeduplicatesRepeatedLocations) {
    auto table = pinned_file("/fixed/repeated.parquet");
    table.files.push_back(table.files.front());
    const TableCatalog fixed{{"t", table}};
    const auto query = projection(table);
    EXPECT_TRUE(application->is_fragment_candidate(query, fixed, 4, {}, {}));
    expect_inputs(fragment_job(table), {"file:///fixed/repeated.parquet", "file:///fixed/repeated.parquet"});
    const auto full = production(query, fixed);
    expect_inputs(full.query, {"file:///fixed/repeated.parquet", "file:///fixed/repeated.parquet"});
}

TEST_F(NativeReadComparison, FragmentJobPreservesTypedEmptySplit) {
    auto table = pinned_file("/fixed/empty.parquet");
    table.files.clear();
    table.empty_source = true;
    const auto query = projection(table);
    const TableCatalog fixed{{"t", table}};
    EXPECT_TRUE(application->is_fragment_candidate(query, fixed, 4, {}, {}));
    expect_inputs(fragment_job(table), {});
    expect_inputs(production(query, fixed).query, {});
}

TEST_F(NativeReadComparison, FragmentAdmissionLeavesOrderedLimitToOrdinaryPlanning) {
    const auto table = pinned_file("/fixed/a.parquet");
    const TableCatalog fixed{{"t", table}};
    auto query = projection(table);
    ASSERT_TRUE(application->is_fragment_candidate(query, fixed, 4, {}, {}));
    auto &block = query.native_blocks.front();
    block.order.push_back({test::query_column(query, 1, "k"), false, true});
    EXPECT_FALSE(application->is_fragment_candidate(query, fixed, 4, {}, {}));
    block.has_slice = true;
    block.limit = 3;
    EXPECT_FALSE(application->is_fragment_candidate(query, fixed, 4, {}, {}));
    const auto ordered = production(query, fixed);
    EXPECT_NO_THROW(validate_plan(ordered.query));
    block.order.clear();
    EXPECT_FALSE(application->is_fragment_candidate(query, fixed, 4, {}, {}));
}

TEST_F(NativeReadComparison, FragmentAdmissionRequiresAnExistingPin) {
    const TableDefinition table({"/fixed/a.parquet"}, fields);
    EXPECT_FALSE(application->is_fragment_candidate(projection(table), {{"t", table}}, 4, {}, {}));
}

TEST_F(NativeReadComparison, FragmentAdmissionRejectsNarrowedDuplicateOutput) {
    const auto table = pinned_file("/fixed/a.parquet");
    auto query = projection(table);
    ASSERT_TRUE(application->is_fragment_candidate(query, {{"t", table}}, 4, {}, {}));
    query.native_blocks.front().output_schema.at(2).nullable = false;
    ASSERT_TRUE(application->is_fragment_candidate(query, {{"t", table}}, 4, {}, {}));
    FragmentReadProof proof{fragment_job(table).validation, {}};
    ASSERT_TRUE(proof.validation);
    unsigned calls = 0;
    EXPECT_FALSE(try_compile_fragment_read(query, {{"t", table}}, *runtime, 4, proof,
        [&](physical::SourcePartitionDomain domain) {
            ++calls;
            return physical::fixed_source_domain_partitions(domain);
        }));
    EXPECT_FALSE(proof.validation);
    EXPECT_TRUE(proof.eliminated_scans.empty());
    EXPECT_EQ(calls, 0u);
}

TEST_F(NativeReadComparison, FragmentValidationCannotSurviveAnIndependentRequest) {
    const auto table = pinned_file("/fixed/a.parquet");
    const TableCatalog fixed{{"t", table}};
    auto query = projection(table);
    unsigned calls = 0;
    const auto split = [&](physical::SourcePartitionDomain domain) {
        ++calls;
        return physical::fixed_source_domain_partitions(domain);
    };
    FragmentReadProof proof;
    ASSERT_TRUE(try_compile_fragment_read(query, fixed, *runtime, 4, proof, split));
    ASSERT_TRUE(proof.validation);
    ASSERT_EQ(calls, 1u);
    // The same object now has a different public name from its expression.
    // Candidate shape and pinned files alone cannot establish validity.
    auto &field = query.native_blocks.front().output_schema.back();
    const auto original = field.name;
    field.name = "unbound";
    EXPECT_THROW(application->is_fragment_candidate(query, fixed, 4, {}, {}), std::invalid_argument);
    EXPECT_THROW(application->compile_fragment_job(query, fixed, 4, [] {}), std::invalid_argument);
    EXPECT_THROW(compile_fragment_read(query, fixed, *runtime, 4), std::invalid_argument);
    EXPECT_THROW(try_compile_fragment_read(query, fixed, *runtime, 4, proof, split), std::invalid_argument);
    EXPECT_FALSE(proof.validation);
    EXPECT_EQ(calls, 1u);
    field.name = original;
    ASSERT_TRUE(try_compile_fragment_read(query, fixed, *runtime, 4, proof, split));
    EXPECT_TRUE(proof.validation);
    EXPECT_EQ(calls, 2u);
}

TEST_F(NativeReadComparison, FragmentAdmissionDoesNotConsumePendingPruning) {
    const auto table = pinned_file("/fixed/a.parquet");
    const auto query = projection(table);
    const TableCatalog fixed{{"t", table}};
    bool invoked = false;
    PartitionFileSelectors selectors;
    selectors[{"t", "k"}] = PartitionFileSelector{17, [&](const std::set<int64_t> &) {
        invoked = true;
        return std::set<std::string>{};
    }, table.snapshot};
    EXPECT_FALSE(application->is_fragment_candidate(query, fixed, 4, {}, selectors));
    EXPECT_FALSE(invoked);
    EXPECT_TRUE(application->is_fragment_candidate(query, fixed, 4, {}, {}));
}

TEST_F(NativeReadComparison, FragmentAdmissionRespectsDisabledProjectionRules) {
    const auto table = pinned_file("/fixed/a.parquet");
    const auto query = projection(table);
    const TableCatalog fixed{{"t", table}};
    for (const auto rule : {NativeOptimizerRule::FilterPushdown, NativeOptimizerRule::UnusedColumns}) {
        SCOPED_TRACE(static_cast<int>(rule));
        NativePlanningOptions options;
        options.optimizer.rules[rule] = false;
        EXPECT_FALSE(application->is_fragment_candidate(query, fixed, 4, options, {}));
    }
    EXPECT_TRUE(application->is_fragment_candidate(query, fixed, 4, {}, {}));
}

TEST_F(NativeReadComparison, FragmentAdmissionPropagatesStaleSnapshot) {
    auto table = pinned_file("/fixed/a.parquet");
    const auto query = projection(table);
    ++table.snapshot->snapshot_id;
    try {
        (void)application->is_fragment_candidate(query, {{"t", table}}, 4, {}, {});
        FAIL() << "a stale source must stop planning";
    } catch (const NativeQueryPlanningError &error) {
        EXPECT_EQ(error.phase, "source_binding");
        EXPECT_EQ(error.code, "stale_source_snapshot");
    }
}

TEST_F(NativeReadComparison, EarlyProjectionDeclineRetainsSourceAndCancellationChecks) {
    auto table = pinned_file("/fixed/a.parquet");
    auto query = projection(table);
    const auto key = test::query_column(query, 1, "k");
    test::query_outputs(query, {{"sum_keys", arithmetic_expression(ExpressionKind::Add, key, key)}});
    unsigned calls = 0;
    const auto split = [&](physical::SourcePartitionDomain domain) {
        ++calls;
        return physical::fixed_source_domain_partitions(domain);
    };
    FragmentReadProof proof;
    const auto attempt = [&](const NativePlanningCancellation &cancel = {}) {
        return try_compile_fragment_read(query, {{"t", table}}, *runtime, 4, proof, split, {}, cancel);
    };
    EXPECT_FALSE(attempt());
    EXPECT_FALSE(application->is_fragment_candidate(query, {{"t", table}}, 4, {}, {}));
    EXPECT_THROW(application->compile_fragment_job(query, {{"t", table}}, 4, [] {}, true), std::invalid_argument);
    ++table.snapshot->snapshot_id;
    EXPECT_THROW(attempt(), NativeQueryPlanningError);
    --table.snapshot->snapshot_id;
    table.files.clear();
    table.empty_source = true;
    table.statistics.emplace();
    table.statistics->rows_known = true;
    table.statistics->rows = 1;
    EXPECT_THROW(attempt(), std::invalid_argument);
    EXPECT_THROW(application->is_fragment_candidate(query, {{"t", table}}, 4, {}, {}), std::invalid_argument);
    CancellationSource stop;
    NativePlanningCancellationScope scope(CancellationContext{}.with(stop.token()));
    stop.cancel();
    EXPECT_THROW(attempt(scope.cancellation()), Cancelled);
    table.statistics->rows = 0;
    EXPECT_FALSE(attempt());
    EXPECT_FALSE(proof.validation);
    EXPECT_TRUE(proof.eliminated_scans.empty());
    EXPECT_EQ(calls, 0u);
}

TEST_F(NativeReadComparison, FragmentExpansionPropagatesInvalidRowGroupCoverage) {
    auto table = pinned_file("/fixed/broken.parquet");
    table.file_statistics["/fixed/broken.parquet"].rows = 4;
    table.file_row_groups["/fixed/broken.parquet"] = {{0, 2, 6}, {3, 1, 6}};
    auto query = projection(table);
    EXPECT_TRUE(application->is_fragment_candidate(query, {{"t", table}}, 4, {}, {}));
    EXPECT_THROW(fragment_job(table), physical::InvalidPhysicalPlan);

    query.native_blocks.front().filter = comparison_expression("=", integer_expression(1), integer_expression(0));
    unsigned calls = 0;
    const auto split = [&](physical::SourcePartitionDomain domain) {
        ++calls;
        return physical::fixed_source_domain_partitions(domain);
    };
    FragmentReadProof proof;
    EXPECT_THROW(try_compile_fragment_read(query, {{"t", table}}, *runtime, 4, proof, split),
        physical::InvalidPhysicalPlan);
    EXPECT_EQ(calls, 0u);
    EXPECT_FALSE(proof.validation);
    EXPECT_TRUE(proof.eliminated_scans.empty());
}

TEST_F(NativeReadComparison, FragmentExpansionUsesProviderTaskIdsAndSliceOrderOnce) {
    auto table = pinned_file("/fixed/a.parquet");
    table.files.emplace_back("/fixed/b.parquet");
    table.files.emplace_back("/fixed/c.parquet");
    unsigned calls = 0;
    const auto split = [&](physical::SourcePartitionDomain domain) {
        ++calls;
        EXPECT_EQ(domain.ranges.size(), 3u);
        return std::vector<physical::PhysicalSourcePartition>{{19, {{1, {}}, {0, {}}}}, {7, {{2, {}}}}};
    };
    FragmentReadProof proof;
    const auto plan = try_compile_fragment_read(projection(table), {{"t", table}}, *runtime, 4, proof, split);
    EXPECT_EQ(calls, 1u);
    ASSERT_TRUE(plan && execution_plan_matches_validation(*plan, proof.validation));
    const auto &tasks = plan->stages.at(0).tasks;
    ASSERT_EQ(tasks.size(), 2u);
    EXPECT_EQ(tasks[0].id, 19u);
    EXPECT_EQ(tasks[1].id, 7u);
    ASSERT_EQ(tasks[0].inputs.size(), 2u);
    EXPECT_EQ(tasks[0].inputs[0].uri, "file:///fixed/b.parquet");
    EXPECT_EQ(tasks[0].inputs[1].uri, "file:///fixed/a.parquet");
    EXPECT_EQ(tasks[0].input_ports.at(0).inputs, (std::vector<uint32_t>{0, 1}));
    ASSERT_EQ(tasks[1].inputs.size(), 1u);
    EXPECT_EQ(tasks[1].inputs.front().uri, "file:///fixed/c.parquet");
}

TEST_F(NativeReadComparison, FragmentExpansionKeepsBoundProjectionAcrossSplitCallback) {
    const auto table = pinned_file("/fixed/a.parquet");
    auto query = projection(table);
    const fragment_job_detail::ReadContract contract(query, JoinStrategy::Auto);
    unsigned calls = 0;
    const auto split = [&](physical::SourcePartitionDomain domain) {
        ++calls;
        // Reuse the request storage after binding. Neither task expansion
        // nor the Job contract may consult the new fields or snapshot.
        auto &block = query.native_blocks.front();
        auto &field = block.output_schema.at(1);
        field.name = block.projections.at(1).name = "changed";
        ++field.id;
        field.nullable = !field.nullable;
        ++query.relational->relations.front().definition.snapshot->snapshot_id;
        return physical::fixed_source_domain_partitions(domain);
    };
    FragmentReadProof proof;
    const auto plan = try_compile_fragment_read(query, {{"t", table}}, *runtime, 4, proof, split);
    ASSERT_EQ(calls, 1u);
    ASSERT_TRUE(plan && execution_plan_matches_validation(*plan, proof.validation));
    EXPECT_EQ(result_schema(*plan), expected);
    ASSERT_EQ(plan->snapshots.size(), 1u);
    EXPECT_EQ(plan->snapshots.front().snapshot_id, 11);
    const auto stages = contract.compile_stages(*plan, 4);
    ASSERT_EQ(stages.size(), 1u);
    EXPECT_TRUE(stages.front().parents.empty());
    EXPECT_FALSE(stages.front().exchange);
}

TEST_F(NativeReadComparison, FragmentJobRejectsDifferentFieldIdentityWithSameResult) {
    auto table = pinned_file("/fixed/a.parquet");
    const fragment_job_detail::ReadContract contract(projection(table), JoinStrategy::Auto);
    table.schema.at(1).id = 99;
    const auto plan = compile_fragment_read(projection(table), {{"t", table}}, *runtime, 4);
    ASSERT_EQ(result_schema(plan), expected);
    EXPECT_THROW(contract.compile_stages(plan, 4), std::invalid_argument);
}

TEST_F(NativeReadComparison, FragmentJobRejectsDifferentSnapshotWithSameFields) {
    auto table = pinned_file("/fixed/a.parquet");
    const fragment_job_detail::ReadContract contract(projection(table), JoinStrategy::Auto);
    ++table.snapshot->snapshot_id;
    const auto plan = compile_fragment_read(projection(table), {{"t", table}}, *runtime, 4);
    ASSERT_EQ(result_schema(plan), expected);
    EXPECT_THROW(contract.compile_stages(plan, 4), std::invalid_argument);
}

TEST_F(NativeReadComparison, FragmentJobRejectsSwappedAliasesOfRepeatedColumn) {
    const auto table = pinned_file("/fixed/a.parquet");
    auto query = projection(table);
    const fragment_job_detail::ReadContract contract(query, JoinStrategy::Auto);
    const auto key = test::query_column(query, 1, "k");
    const auto value = test::query_column(query, 1, "v");
    test::query_outputs(query, {{"k", key}, {"b", value}, {"a", value}});
    const auto plan = compile_fragment_read(query, {{"t", table}}, *runtime, 4);
    ASSERT_EQ(result_schema(plan).at(1).name, "b");
    EXPECT_THROW(contract.compile_stages(plan, 4), std::invalid_argument);
}

TEST_F(NativeReadComparison, GroupedBucketsUseStableMapDomainWithoutReorderingSplits) {
    auto table = pinned_file("/fixed/a.parquet");
    table.files.emplace_back("/fixed/b.parquet");
    unsigned calls = 0;
    const auto split = [&](physical::SourcePartitionDomain) {
        ++calls;
        return std::vector<physical::PhysicalSourcePartition>{{19, {{0, {}}}}, {7, {{1, {}}}}};
    };
    FragmentReadProof proof;
    auto plan = try_compile_fragment_read(grouped(table), {{"t", table}}, *runtime, 4, proof, split);
    EXPECT_EQ(calls, 1u);
    ASSERT_TRUE(plan && execution_plan_matches_validation(*plan, proof.validation));
    const auto &maps = plan->stages.at(0).tasks;
    ASSERT_EQ(maps.size(), 2u);
    EXPECT_EQ(maps[0].id, 19u);
    EXPECT_EQ(maps[0].inputs.at(0).uri, "file:///fixed/a.parquet");
    EXPECT_EQ(maps[1].id, 7u);
    EXPECT_EQ(maps[1].inputs.at(0).uri, "file:///fixed/b.parquet");
    auto &buckets = plan->stages.at(1).tasks;
    ASSERT_EQ(buckets.size(), 4u);
    for (const auto &task : buckets) {
        const auto &input = task.inputs.at(0);
        ASSERT_TRUE(input.producer && input.shuffle);
        EXPECT_EQ(input.producer->task_id, 7u);
        EXPECT_EQ(input.shuffle->map_begin, 0u);
        EXPECT_EQ(input.shuffle->map_end, 2u);
    }
    auto &input = buckets.at(2).inputs.at(0);
    const auto rejected = [&](const char *reason) {
        try {
            validate_plan(*plan);
            FAIL() << "accepted malformed Shuffle read";
        } catch (const std::invalid_argument &error) {
            EXPECT_NE(std::string(error.what()).find(reason), std::string::npos) << error.what();
        }
    };
    input.producer->task_id = 19;
    rejected("shared map anchor differs from stable domain");
    input.producer->task_id = 7;
    input.shuffle->map_end = 1;
    rejected("incomplete/overlapping shared Shuffle coverage");
}

TEST_F(NativeReadComparison, CancellationDuringSplitStopsFragmentPlanningBeforeValidation) {
    const auto table = pinned_file("/fixed/a.parquet");
    const auto query = projection(table);
    const TableCatalog fixed{{"t", table}};
    CancellationSource stop;
    NativePlanningCancellationScope scope(CancellationContext{}.with(stop.token()));
    unsigned calls = 0;
    const auto split = [&](physical::SourcePartitionDomain domain) {
        ++calls;
        stop.cancel();
        return physical::fixed_source_domain_partitions(domain);
    };
    FragmentReadProof proof;
    EXPECT_THROW(try_compile_fragment_read(query, fixed, *runtime, 4, proof, split, {}, scope.cancellation()), Cancelled);
    EXPECT_EQ(calls, 1u);
    EXPECT_FALSE(proof.validation);
    EXPECT_TRUE(proof.eliminated_scans.empty());
    const auto next = try_compile_fragment_read(query, fixed, *runtime, 4, proof, physical::fixed_source_domain_partitions);
    EXPECT_TRUE(next && execution_plan_matches_validation(*next, proof.validation));
}

TEST_F(NativeReadComparison, FragmentExpansionRejectsAnIncompleteSplitProvider) {
    auto table = pinned_file("/fixed/a.parquet");
    table.files.emplace_back("/fixed/b.parquet");
    const auto query = projection(table);
    unsigned calls = 0;
    const auto incomplete = [&](physical::SourcePartitionDomain domain) {
        ++calls;
        auto splits = physical::fixed_source_domain_partitions(domain);
        splits.pop_back();
        return splits;
    };
    FragmentReadProof proof;
    EXPECT_THROW(try_compile_fragment_read(query, {{"t", table}}, *runtime, 4, proof, incomplete),
        physical::InvalidPhysicalPlan);
    EXPECT_EQ(calls, 1u);
    EXPECT_FALSE(proof.validation);
    EXPECT_TRUE(proof.eliminated_scans.empty());
}

TEST_F(NativeReadComparison, OptimizedEmptyProjectionRetainsItsIdentityWithoutSplits) {
    const auto table = pinned_file("/fixed/a.parquet");
    auto query = projection(table);
    query.native_blocks.front().filter = comparison_expression("=", integer_expression(1), integer_expression(0));
    const TableCatalog fixed{{"t", table}};
    ASSERT_TRUE(application->is_fragment_candidate(query, fixed, 4, {}, {}));
    unsigned calls = 0;
    const auto split = [&](physical::SourcePartitionDomain domain) {
        ++calls;
        return physical::fixed_source_domain_partitions(domain);
    };
    FragmentReadProof proof;
    const auto plan = try_compile_fragment_read(query, fixed, *runtime, 4, proof, split);
    ASSERT_TRUE(plan && execution_plan_matches_validation(*plan, proof.validation));
    EXPECT_EQ(calls, 0u);
    ASSERT_EQ(proof.eliminated_scans.size(), 1u);
    ASSERT_EQ(plan->stages.size(), 1u);
    EXPECT_EQ(plan->partition_count, 0u);
    const auto &stage = plan->stages.front();
    ASSERT_TRUE(stage.native_fragment);
    EXPECT_TRUE(stage.tasks.empty());
    EXPECT_TRUE(stage.native_fragment->sources.empty());
    EXPECT_EQ(result_schema(*plan), expected);
    const fragment_job_detail::ReadContract contract(query, JoinStrategy::Auto);
    const auto stages = contract.compile_stages(*plan, 4, proof.eliminated_scans);
    ASSERT_EQ(stages.size(), 1u);
    EXPECT_TRUE(stages.front().parents.empty());
    EXPECT_FALSE(stages.front().exchange);
    EXPECT_THROW(contract.compile_stages(*plan, 4), std::invalid_argument);
    auto wrong = proof.eliminated_scans;
    ++wrong.front().schema.front().id;
    EXPECT_THROW(contract.compile_stages(*plan, 4, wrong), std::invalid_argument);
    auto stale = *plan;
    ++stale.snapshots.front().snapshot_id;
    EXPECT_THROW(contract.compile_stages(stale, 4, proof.eliminated_scans), std::invalid_argument);

    // A subsequent decline must not inherit the empty result or its proof.
    test::query_outputs(query, {{"constant", integer_expression(1)}});
    EXPECT_FALSE(try_compile_fragment_read(query, fixed, *runtime, 4, proof, split));
    EXPECT_FALSE(proof.validation);
    EXPECT_TRUE(proof.eliminated_scans.empty());
    EXPECT_EQ(calls, 0u);
}

TEST_F(NativeReadComparison, FragmentJobRequiresPinnedSourceAndDirectColumns) {
    auto table = pinned_file("/fixed/a.parquet");
    auto compiled = fragment_job(table);
    ASSERT_TRUE(compiled.validation && compiled.native_job && compiled.result_action_factory);
    const auto &job = *compiled.native_job;
    ASSERT_TRUE(job.fragment && job.make_metrics_completion);
    EXPECT_EQ(job.fragment->definition, compiled.validation);
    ASSERT_EQ(job.stages.size(), 1u);
    const auto &source = job.stages.front();
    ASSERT_TRUE(source.provenance);
    EXPECT_EQ(source.provenance, job.fragment->provenance);
    const auto *origin = std::get_if<scheduler::FragmentOrigin>(&source.provenance->origin);
    ASSERT_TRUE(origin);
    EXPECT_EQ(origin->execution_stage, compiled.result_stage);
    EXPECT_EQ(origin->output_port, compiled.result_port);
    const auto &inputs = compiled.stages.at(0).native_fragment->sources;
    ASSERT_EQ(inputs.size(), 1u);
    EXPECT_EQ(inputs.front().port, 1u);
    EXPECT_EQ(inputs.front().identity, "t");
    EXPECT_TRUE(source.parents.empty());
    EXPECT_TRUE(execution_plan_matches_validation(compiled, compiled.validation));
    expect_inputs(compiled, {"file:///fixed/a.parquet"});

    auto computed = projection(table);
    test::query_outputs(computed, {{"constant", integer_expression(1)}});
    EXPECT_THROW(application->compile_fragment_job(computed, {{"t", table}}, 4, [] {}), std::invalid_argument);
    auto changed = table;
    ++changed.snapshot->snapshot_id;
    EXPECT_THROW(application->compile_fragment_job(projection(table), {{"t", changed}}, 4, [] {}),
        NativeQueryPlanningError);
    table.snapshot.reset();
    EXPECT_THROW(fragment_job(table), std::invalid_argument);
}

TEST_F(NativeReadComparison, SharedJobKeepsOneSplitDomainAndTwoIndependentReads) {
    auto table = pinned_file("/fixed/events");
    const auto join = test::shared_join_query_fixture(table);
    const auto groups = test::grouped_union_query(table);
    for (const auto &query : {join, groups}) {
        const auto local = application->compile_fragment_job(query, {{"events", table}}, 4, [] {});
        ASSERT_EQ(local.stages.size(), 1u);
        EXPECT_TRUE(local.native_job->fragment->writers.empty());
    }
    NativePlanningOptions options;
    options.join_strategy = JoinStrategy::Shuffle;
    const auto forced = application->compile_fragment_job(join, {{"events", table}}, 1, [] {}, false, options);
    ASSERT_EQ(forced.stages.size(), 2u);
    EXPECT_EQ(forced.stages.back().tasks.at(0).input_ports.size(), 2u);

    table.file_statistics["/fixed/events"].rows = 4;
    table.file_statistics["/fixed/events"].data_bytes = 12;
    table.file_row_groups["/fixed/events"] = {{0, 2, 6}, {2, 2, 6}};
    options.join_strategy = JoinStrategy::Auto;
    options.source_partition_bytes = 10;
    options.source_file_open_cost_bytes = 1;
    for (const bool grouped : {false, true}) {
        auto plan = application->compile_fragment_job(grouped ? groups : join, {{"events", table}}, 4,
            [] {}, false, options);
        ASSERT_TRUE(plan.native_job && plan.native_job->fragment);
        const auto &job = *plan.native_job;
        ASSERT_EQ(plan.stages.size(), grouped ? 4u : 2u);
        ASSERT_EQ(job.stages.size(), 2u);
        ASSERT_EQ(job.fragment->writers.size(), 1u);
        EXPECT_EQ(job.stages.back().parents, (std::vector<int32_t>{job.stages.front().id}));
        EXPECT_EQ(job.stages.back().execution_stage, plan.result_stage);
        const auto &writer = plan.stages.front();
        ASSERT_EQ(writer.tasks.size(), 2u);
        for (size_t i = 0; i < 2; ++i) {
            const auto &range = writer.tasks[i].inputs.at(0).range;
            ASSERT_TRUE(range);
            EXPECT_EQ(range->begin, i * 2);
            EXPECT_EQ(range->end, i * 2 + 2);
        }
        if (grouped) {
            // The fixed scan, two CTE readers and two grouped outputs
            // coexist on the same connection and need separate ports.
            std::set<uint32_t> ports;
            for (const auto &stage : plan.stages) {
                ASSERT_TRUE(stage.native_fragment);
                for (const auto &source : stage.native_fragment->sources)
                    EXPECT_TRUE(ports.insert(source.port).second);
            }
            EXPECT_EQ(ports.size(), 5u);
        }
        for (const auto &task : plan.stages.back().tasks) {
            ASSERT_EQ(task.input_ports.size(), 2u);
            EXPECT_NE(task.input_ports[0].port, task.input_ports[1].port);
            for (const auto &input : task.inputs) {
                ASSERT_TRUE(input.producer);
                if (grouped) {
                    EXPECT_FALSE(input.shuffle);
                    EXPECT_EQ(input.producer->task_id, task.id);
                } else {
                    EXPECT_EQ(input.producer->stage_id, writer.id);
                    EXPECT_EQ(input.producer->partition, task.id);
                }
            }
        }
        auto &second = plan.stages.at(grouped ? 2 : 1).tasks.back().inputs.back();
        ASSERT_TRUE(second.shuffle);
        EXPECT_EQ(second.shuffle->map_begin, 0u);
        EXPECT_EQ(second.shuffle->map_end, 2u);
        --second.shuffle->map_end;
        EXPECT_THROW(validate_plan(plan), std::invalid_argument);
    }
}

TEST_F(NativeReadComparison, SharedJobRequiresExplicitCompatibleReadersAndControls) {
    const auto table = pinned_file("/fixed/events");
    const TableCatalog fixed{{"events", table}};
    const auto join = test::shared_join_query_fixture(table);
    for (const auto &unsupported : {test::shared_join_query_fixture(table, true),
            test::grouped_union_query(table, true), test::shared_union(table)}) {
        EXPECT_FALSE(application->is_fragment_candidate(unsupported, fixed, 4, {}, {}));
        EXPECT_THROW(application->compile_fragment_job(unsupported, fixed, 4, [] {}), std::invalid_argument);
    }
    auto reversed = test::grouped_union_query(table);
    auto &root = reversed.native_blocks.back();
    std::swap(root.left, root.right);
    EXPECT_TRUE(application->is_fragment_candidate(reversed, fixed, 4, {}, {}));
    NativePlanningOptions options;
    options.join_strategy = JoinStrategy::BroadcastRight;
    EXPECT_FALSE(application->is_fragment_candidate(join, fixed, 4, options, {}));
    options.join_strategy = JoinStrategy::Auto;
    options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
    EXPECT_FALSE(application->is_fragment_candidate(join, fixed, 4, options, {}));
    EXPECT_THROW(application->compile_fragment_job(join, fixed, 4, [] {}, true), std::invalid_argument);
}

TEST_F(NativeReadComparison, SharedJobRejectsNarrowedNullabilityAtDefinitionAndUnion) {
    auto table = pinned_file("/fixed/events");
    // Neither alias reads this column. A Join key or projection mismatch
    // must not mask a missing check at the definition boundary.
    table.schema.push_back({39, "unused", {LogicalTypeId::BigInt}, true});
    const TableCatalog fixed{{"events", table}};
    const auto eligible = [&](const NativeQuery &query) {
        return application->is_fragment_candidate(query, fixed, 4, {}, {});
    };
    auto join = test::shared_join_query_fixture(table);
    auto &definition = join.native_blocks.front();
    ASSERT_TRUE(eligible(join));
    auto &unused = definition.projections.back().expression;
    const auto original = unused;
    auto incorrect = std::make_shared<BoundExpression>(*original);
    incorrect->nullable = false;
    unused = incorrect;
    EXPECT_FALSE(eligible(join));
    unused = original;
    definition.output_schema.back().nullable = false;
    for (auto &input : join.native_blocks.back().inputs) input.schema = definition.output_schema;
    EXPECT_FALSE(eligible(join));

    auto groups = test::grouped_union_query(table);
    auto &root = groups.native_blocks.back();
    root.output_schema.front().nullable = false;
    EXPECT_FALSE(eligible(groups));
    root.output_schema.front().nullable = true;
    // Only the right operand now contributes NULLs to the second slot.
    auto &right = groups.native_blocks.at(root.right - 1);
    std::swap(right.projections.front().expression, right.projections.back().expression);
    right.output_schema.front().nullable = false;
    right.output_schema.back().nullable = true;
    EXPECT_FALSE(eligible(groups));
    root.output_schema.back().nullable = true;
    EXPECT_TRUE(eligible(groups));
}

TEST_F(NativeReadComparison, JoinJobPreservesEachSourceSplitAndExplicitStrategy) {
    auto tables = pin_join({{"orders", pinned_file("/fixed/o")}, {"customers", pinned_file("/fixed/c")}});
    EXPECT_EQ(join_job(tables, JoinStrategy::Auto).stages.size(), 1u);
    EXPECT_EQ(join_job(tables, JoinStrategy::Shuffle, 1).stages.size(), 3u);
    EXPECT_EQ(join_job(tables, JoinStrategy::BroadcastRight).stages.size(), 2u);
    auto &orders = tables.at("orders");
    auto &customers = tables.at("customers");
    orders.file_statistics["/fixed/o"].rows = 4;
    orders.file_statistics["/fixed/o"].data_bytes = 12;
    orders.file_row_groups["/fixed/o"] = {{0, 2, 6}, {2, 2, 6}};
    customers.files.emplace_back("/fixed/d");
    customers.schema.front().id = 31;
    for (const auto &file : customers.files) {
        customers.file_statistics[file.string()].rows = 2;
        customers.file_statistics[file.string()].data_bytes = 4;
    }
    auto query = joined(tables);
    auto &relations = query.relational->relations;
    auto &inputs = query.native_blocks.front().inputs;
    relations[0].id = inputs[0].source = 9;
    relations[1].id = inputs[1].source = 8;
    std::reverse(relations.begin(), relations.end());
    NativePlanningOptions options;
    options.source_partition_bytes = 10;
    options.source_file_open_cost_bytes = 1;
    for (const auto strategy : {JoinStrategy::Auto, JoinStrategy::BroadcastRight}) {
        options.join_strategy = strategy;
        const bool broadcast = strategy == JoinStrategy::BroadcastRight;
        const auto plan = application->compile_fragment_job(query, tables, 1, [] {}, false, options);
        ASSERT_TRUE(plan.native_job && plan.native_job->fragment);
        const auto &job = *plan.native_job;
        ASSERT_EQ(job.stages.size(), broadcast ? 2u : 3u);
        ASSERT_EQ(job.fragment->writers.size(), job.stages.size() - 1);
        const auto &result = plan.stages.at(plan.result_stage);
        ASSERT_TRUE(result.native_fragment);
        const auto &scans = result.native_fragment->sources;
        ASSERT_EQ(scans.size(), 2u);
        EXPECT_EQ(scans[0].port, 8u);
        EXPECT_EQ(scans[0].identity, "customers");
        EXPECT_EQ(scans[0].schema, scalar_storage_schema(customers.schema));
        EXPECT_EQ(scans[1].port, 9u);
        EXPECT_EQ(scans[1].identity, "orders");
        EXPECT_EQ(scans[1].schema, scalar_storage_schema(orders.schema));
        ASSERT_EQ(job.stages.back().parents.size(), job.stages.size() - 1);
        // Derive the expected order from actual read ports, independently
        // of the reversed Catalog registration and the Job's dense ids.
        const auto &reader = plan.stages.back().tasks.at(0);
        size_t index = 0;
        for (const auto &port : reader.input_ports) {
            if (port.kind == PartitionReadKind::Source) continue;
            const auto &producer = reader.inputs.at(port.inputs.at(0)).producer;
            ASSERT_TRUE(producer);
            const auto id = job.stages.back().parents.at(index++);
            const auto parent = std::find_if(job.stages.begin(), job.stages.end(),
                [&](const auto &stage) { return stage.id == id; });
            ASSERT_NE(parent, job.stages.end());
            EXPECT_EQ(parent->execution_stage, producer->stage_id);
            EXPECT_EQ(parent->output_port, producer->port);
            EXPECT_EQ(parent->exchange, port.exchange);
        }
        EXPECT_EQ(index, job.stages.back().parents.size());
        EXPECT_EQ(plan.stages.back().tasks.size(), broadcast ? 2u : 1u);
        if (!broadcast) EXPECT_NE(job.stages[0].shuffle_id, job.stages[1].shuffle_id);
        for (const auto &stage : plan.stages) {
            if (stage.id == plan.result_stage && !broadcast) continue;
            if (stage.id != plan.result_stage) {
                const auto &edge = stage.exchanges.at(0);
                const auto &origin = std::get<scheduler::FragmentOrigin>(
                    job.fragment->writers.at({stage.id, edge.port})->origin);
                EXPECT_EQ(origin.broadcast, broadcast);
                EXPECT_EQ(bool(origin.shuffle_id), !broadcast);
                if (!broadcast) EXPECT_EQ(edge.single_key(), stage.tasks.size() == 1 ? 31u : 17u);
            }
            if (stage.tasks.size() == 1) {
                EXPECT_EQ(stage.tasks[0].input_ports.at(0).port, 8u);
                EXPECT_EQ(stage.tasks[0].inputs.size(), 2u);
            } else {
                ASSERT_EQ(stage.tasks.size(), 2u);
                for (size_t i = 0; i < 2; ++i) {
                    const auto &task = stage.tasks[i];
                    EXPECT_EQ(task.input_ports.at(0).port, 9u);
                    ASSERT_TRUE(task.inputs.at(0).range);
                    EXPECT_EQ(task.inputs[0].range->begin, i * 2);
                    EXPECT_EQ(task.inputs[0].range->end, i * 2 + 2);
                    if (broadcast) EXPECT_EQ(task.input_ports.at(1).kind, PartitionReadKind::Broadcast);
                }
            }
        }
    }
}

TEST_F(NativeReadComparison, JoinJobUsesIndependentStableMapDomainsAndPairsBuckets) {
    auto tables = pin_join({{"orders", pinned_file("/fixed/o")}, {"customers", pinned_file("/fixed/c")}});
    tables.at("orders").files.emplace_back("/fixed/o2");
    tables.at("customers").files.emplace_back("/fixed/c2");
    tables.at("customers").files.emplace_back("/fixed/c3");
    const auto query = joined(tables);
    for (auto strategy : {JoinStrategy::Shuffle, JoinStrategy::BroadcastRight}) {
        std::multiset<size_t> calls;
        const auto split = [&](physical::SourcePartitionDomain domain) {
            calls.insert(domain.ranges.size());
            using Parts = std::vector<physical::PhysicalSourcePartition>;
            if (domain.ranges.size() == 2) return Parts{{19, {{0, {}}}}, {7, {{1, {}}}}};
            return Parts{{42, {{0, {}}}}, {5, {{1, {}}}}, {11, {{2, {}}}}};
        };
        FragmentReadProof proof;
        auto plan = try_compile_fragment_read(query, tables, *runtime, 4, proof, split, {}, {}, strategy);
        ASSERT_TRUE(plan && execution_plan_matches_validation(*plan, proof.validation));
        EXPECT_EQ(calls, (std::multiset<size_t>{2, 3}));
        auto &tasks = plan->stages.back().tasks;
        const bool broadcast = strategy == JoinStrategy::BroadcastRight;
        ASSERT_EQ(tasks.size(), broadcast ? 2u : 4u);
        for (size_t i = 0; i < tasks.size(); ++i) {
            const auto &task = tasks[i];
            if (broadcast) EXPECT_EQ(task.id, i ? 7u : 19u);
            for (const auto &port : task.input_ports) {
                if (port.kind == PartitionReadKind::Source) continue;
                const auto &input = task.inputs.at(port.inputs.at(0));
                ASSERT_TRUE(input.shuffle && input.producer);
                EXPECT_EQ(input.producer->task_id, port.port == 1 ? 7u : 5u);
                EXPECT_EQ(input.shuffle->map_begin, 0u);
                EXPECT_EQ(input.shuffle->map_end, port.port == 1 ? 2u : 3u);
                EXPECT_EQ(input.producer->partition, broadcast ? 0u : i);
            }
        }
        // The last task must independently prove its own direct edge.
        // A valid first task cannot authorize a truncated read elsewhere.
        const fragment_job_detail::ReadContract contract(query, strategy);
        const auto stages = contract.compile_stages(*plan, 4);
        ASSERT_EQ(stages.size(), broadcast ? 2u : 3u);
        EXPECT_EQ(stages.back().parents.size(), stages.size() - 1);
        auto &build = tasks.back().inputs.at(1);
        ASSERT_TRUE(build.shuffle);
        --build.shuffle->map_end;
        EXPECT_THROW(contract.compile_stages(*plan, 4), std::invalid_argument);
        EXPECT_THROW(validate_plan(*plan), std::invalid_argument);
        ++build.shuffle->map_end;
        if (!broadcast) {
            auto &key = plan->stages.front().exchanges.front().key_fields.at(0);
            const auto original = key;
            key = 28;
            EXPECT_THROW(validate_plan(*plan), std::invalid_argument);
            key = original;
            std::swap(tasks[2].inputs.at(1), tasks[3].inputs.at(1));
            EXPECT_THROW(validate_plan(*plan), std::invalid_argument);
        }
    }
}

TEST_F(NativeReadComparison, JoinJobChecksBothPinsEqualityAndOptimizerControls) {
    auto tables = pin_join({{"orders", pinned_file("/fixed/o")}, {"customers", pinned_file("/fixed/c")}});
    const auto query = joined(tables);
    NativePlanningOptions options;
    options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
    EXPECT_FALSE(application->is_fragment_candidate(query, tables, 4, options, {}));
    EXPECT_FALSE(application->is_fragment_candidate(test::join_query_fixture(tables, "orders", "customers",
        NativeJoinKind::Inner, true), tables, 4, {}, {}));
    EXPECT_THROW(application->compile_fragment_job(query, tables, 4, [] {}, true), std::invalid_argument);
    auto &right = *tables.at("customers").snapshot;
    ++right.snapshot_id;
    EXPECT_THROW(application->is_fragment_candidate(query, tables, 4, {}, {}), NativeQueryPlanningError);
    right.table_id = tables.at("orders").snapshot->table_id;
    EXPECT_FALSE(application->is_fragment_candidate(joined(tables), tables, 4, {}, {}));
}

TEST_F(NativeReadComparison, GroupedJoinBindsOnlyDirectParentsForEachDistribution) {
    auto tables = pin_join({{"orders", pinned_file("/fixed/o")}, {"customers", pinned_file("/fixed/c")}});
    for (auto key : {GroupBy::Customer, GroupBy::Region}) {
        const auto local = grouped_join_job(tables, key, JoinStrategy::Auto);
        ASSERT_EQ(local.stages.size(), 1u);
        EXPECT_TRUE(local.native_job->stages.back().parents.empty());
    }
    tables.at("orders").files.emplace_back("/fixed/o2");
    tables.at("customers").files.emplace_back("/fixed/c2");
    tables.at("customers").files.emplace_back("/fixed/c3");
    for (auto strategy : {JoinStrategy::Auto, JoinStrategy::Shuffle, JoinStrategy::BroadcastRight}) {
        for (auto key : {GroupBy::Customer, GroupBy::Region}) {
            const bool broadcast = strategy == JoinStrategy::BroadcastRight;
            const bool regroup = broadcast || key == GroupBy::Region;
            for (uint32_t buckets : {1u, 4u}) {
                const auto compiled = grouped_join_job(tables, key, strategy, buckets);
                const auto &job = *compiled.native_job;
                const size_t scans = broadcast ? 1 : 2;
                ASSERT_EQ(compiled.stages.size(), scans + (regroup ? 2 : 1));
                ASSERT_EQ(job.stages.size(), compiled.stages.size());
                EXPECT_EQ(job.fragment->writers.size(), job.stages.size() - 1);
                EXPECT_EQ(compiled.stages.back().tasks.size(), buckets);
                std::vector<int32_t> parents;
                std::set<int32_t> shuffles;
                for (size_t i = 0; i < scans; ++i) {
                    const auto &scan = job.stages[i];
                    EXPECT_TRUE(scan.parents.empty());
                    EXPECT_EQ(scan.broadcast, broadcast);
                    parents.push_back(scan.id);
                    if (scan.shuffle_id) shuffles.insert(*scan.shuffle_id);
                }
                const auto &join = job.stages.at(scans);
                EXPECT_EQ(join.parents, parents);
                if (!regroup) {
                    EXPECT_EQ(join.id, job.result_stage);
                    EXPECT_EQ(compiled.stages.back().native_fragment->partitioning.scope,
                        NativePartitionScope::HashJoinAggregate);
                    continue;
                }
                ASSERT_TRUE(join.shuffle_id);
                EXPECT_TRUE(shuffles.insert(*join.shuffle_id).second);
                EXPECT_EQ(shuffles.size(), broadcast ? 1u : 3u);
                EXPECT_EQ(job.stages.back().parents, (std::vector<int32_t>{join.id}));
                const auto &middle = compiled.stages[scans];
                const auto &group = *compiled.stages.back().native_fragment;
                EXPECT_EQ(middle.tasks.size(), broadcast ? 2u : buckets);
                EXPECT_EQ(group.partitioning.scope, NativePartitionScope::HashAggregate);
                EXPECT_EQ(stage_output_schema(middle), group.sources.at(0).schema);
                EXPECT_EQ(middle.exchanges.at(0).single_key(), group.partitioning.keys.at(0).field);
                for (const auto &task : compiled.stages.back().tasks) {
                    const auto &input = task.inputs.at(0);
                    ASSERT_TRUE(input.producer && input.shuffle);
                    EXPECT_EQ(input.producer->stage_id, middle.id);
                    EXPECT_EQ(input.shuffle->map_end, middle.tasks.size());
                }
            }
        }
    }
}

TEST_F(NativeReadComparison, DisablingHashReuseOnlyAddsTheMissingMultiBucketGroupExchange) {
    auto tables = pin_join({{"orders", pinned_file("/fixed/o")}, {"customers", pinned_file("/fixed/c")}});
    const auto stages = [&](GroupBy key, JoinStrategy strategy, uint32_t buckets) {
        return grouped_join_job(tables, key, strategy, buckets, false).stages.size();
    };
    EXPECT_EQ(stages(GroupBy::Customer, JoinStrategy::Auto, 4), 1u);
    tables.at("orders").files.emplace_back("/fixed/o2");
    for (auto strategy : {JoinStrategy::Auto, JoinStrategy::Shuffle}) {
        EXPECT_EQ(stages(GroupBy::Customer, strategy, 1), 3u);
        EXPECT_EQ(stages(GroupBy::Customer, strategy, 4), 4u);
        EXPECT_EQ(stages(GroupBy::Region, strategy, 4), 4u);
    }
    EXPECT_EQ(stages(GroupBy::Customer, JoinStrategy::BroadcastRight, 4), 3u);
}

TEST_F(NativeReadComparison, GroupedJoinDistinguishesSameFieldIdAcrossBindings) {
    const auto tables = pin_join({{"orders", pinned_file("/fixed/o")}, {"customers", pinned_file("/fixed/c")}});
    auto query = joined_group(tables, GroupBy::Region);
    auto &block = query.native_blocks.front();
    query.relational->relations[0].id = block.inputs[0].source = 19;
    query.relational->relations[1].id = block.inputs[1].source = 7;
    std::reverse(query.relational->relations.begin(), query.relational->relations.end());
    NativePlanningOptions options;
    options.join_strategy = JoinStrategy::BroadcastRight;
    const auto compiled = application->compile_fragment_job(query, tables, 4, [] {}, false, options);
    ASSERT_EQ(compiled.stages.size(), 3u);
    EXPECT_EQ(compiled.stages.front().native_fragment->sources.at(0).port, 7u);
    EXPECT_EQ(compiled.stages[1].native_fragment->partitioning.probe_port, 19u);
    block.output_schema.back().nullable = false;
    EXPECT_FALSE(application->is_fragment_candidate(query, tables, 4, options, {}));
    block.output_schema.back().nullable = true;
    block.projections[0].expression = test::query_column(query, 1, "v");
    EXPECT_FALSE(application->is_fragment_candidate(query, tables, 4, options, {}));
}

TEST_F(NativeReadComparison, GroupedJobBindsOneWriterForEveryBucketCountAndPreservesRanges) {
    auto table = pinned_file("/fixed/large.parquet");
    auto &stats = table.file_statistics["/fixed/large.parquet"];
    stats.rows = 4;
    stats.data_bytes = 12;
    table.file_row_groups["/fixed/large.parquet"] = {{0, 2, 6}, {2, 2, 6}};
    NativePlanningOptions options;
    options.source_partition_bytes = 10;
    const auto query = grouped(table);
    for (uint32_t buckets : {1u, 4u}) {
        const auto compiled = application->compile_fragment_job(query, {{"t", table}}, buckets, [] {}, false, options);
        ASSERT_TRUE(compiled.native_job && compiled.native_job->fragment);
        ASSERT_EQ(compiled.stages.size(), 2u);
        const auto &job = *compiled.native_job;
        ASSERT_EQ(job.stages.size(), 2u);
        const auto &writer = compiled.stages.front();
        ASSERT_EQ(writer.tasks.size(), 2u);
        for (size_t i = 0; i < writer.tasks.size(); ++i) {
            const auto &input = writer.tasks[i].inputs.at(0);
            ASSERT_TRUE(input.range);
            EXPECT_EQ(input.range->begin, 2 * i);
            EXPECT_EQ(input.range->end, 2 * i + 2);
        }
        const auto &edge = writer.exchanges.at(0);
        EXPECT_EQ(edge.single_key(), 17u);
        EXPECT_EQ(edge.buckets, buckets);
        EXPECT_EQ(compiled.stages.back().tasks.size(), buckets);
        const auto &map = job.stages.front();
        EXPECT_EQ(map.execution_stage, writer.id);
        EXPECT_EQ(map.exchange, edge.id);
        EXPECT_EQ(map.output_port, edge.port);
        ASSERT_TRUE(map.shuffle_id);
        EXPECT_EQ(map.provenance, job.fragment->writers.at({writer.id, edge.port}));
        EXPECT_EQ(std::get<scheduler::FragmentOrigin>(map.provenance->origin).shuffle_id, map.shuffle_id);
        const auto &result = job.stages.back();
        EXPECT_EQ(result.parents, (std::vector<int32_t>{map.id}));
        EXPECT_EQ(result.id, job.result_stage);
        EXPECT_EQ(result.execution_stage, compiled.result_stage);
        EXPECT_FALSE(result.shuffle_id || result.exchange);
        EXPECT_EQ(result.provenance, job.fragment->provenance);
    }
}

TEST_F(NativeReadComparison, OnlyExplicitDistributedGroupingCanReviseItsResultRead) {
    auto table = pinned_file("/fixed/a");
    NativePlanningOptions options;
    const auto compile = [&](uint32_t buckets) {
        return application->compile_fragment_job(grouped(table), {{"t", table}}, buckets, [] {}, false, options);
    };
    options.coalesce_fragment_result = true;
    EXPECT_FALSE(compile(4).native_job->fragment->coalesce_result);
    table.files.emplace_back("/fixed/b");
    EXPECT_FALSE(compile(1).native_job->fragment->coalesce_result);
    options.adaptive_coalesce = false;
    EXPECT_FALSE(compile(4).native_job->fragment->coalesce_result);
    options.adaptive_coalesce = true;
    options.coalesce_fragment_result = false;
    EXPECT_FALSE(compile(4).native_job->fragment->coalesce_result);
    options.coalesce_fragment_result = true;
    const auto plan = compile(4);
    EXPECT_EQ(plan.native_job->fragment->coalesce_result, plan.result_stage);
    ASSERT_EQ(plan.stages.back().tasks.size(), 4u);
    EXPECT_EQ(plan.stages.back().shuffle_reads.at(0).revision, 0u);
    EXPECT_FALSE(application->compile_fragment_job(projection(table), {{"t", table}}, 4, [] {}, false, options)
        .native_job->fragment->coalesce_result);
}

TEST_F(NativeReadComparison, OnlyDirectSharedHashReadersMayCoalesceTogether) {
    auto table = pinned_file("/fixed/a");
    table.files.emplace_back("/fixed/b");
    NativePlanningOptions options;
    const auto compile = [&](const NativeQuery &query, uint32_t buckets) {
        return application->compile_fragment_job(query, {{"events", table}}, buckets, [] {}, false, options);
    };
    const auto join = test::shared_join_query_fixture(table);
    EXPECT_FALSE(compile(join, 4).native_job->fragment->coalesce_result);
    options.coalesce_fragment_result = true;
    EXPECT_FALSE(compile(join, 1).native_job->fragment->coalesce_result);
    EXPECT_FALSE(compile(test::grouped_union_query(table), 4).native_job->fragment->coalesce_result);
    const auto plan = compile(join, 4);
    EXPECT_EQ(plan.native_job->fragment->coalesce_result, plan.result_stage);
    ASSERT_EQ(plan.native_job->fragment->writers.size(), 1u);
    ASSERT_EQ(plan.native_job->stages.back().parents.size(), 1u);
    const auto &read = plan.stages.back().shuffle_reads.at(0);
    ASSERT_EQ(read.inputs.size(), 2u);
    EXPECT_NE(read.inputs[0].port, read.inputs[1].port);
    EXPECT_EQ(read.inputs[0].exchange, read.inputs[1].exchange);
}

TEST_F(NativeReadComparison, OnlyDirectTwoWriterHashJoinsMayReviseBothReads) {
    auto tables = pin_join({{"orders", pinned_file("/fixed/o")}, {"customers", pinned_file("/fixed/c")}});
    NativePlanningOptions options;
    options.source_small_file_packing = false;
    const auto compile = [&](const NativeQuery &query, uint32_t buckets = 4) {
        return application->compile_fragment_job(query, tables, buckets, [] {}, false, options);
    };
    options.coalesce_fragment_result = true;
    EXPECT_FALSE(compile(joined(tables)).native_job->fragment->coalesce_result);
    tables.at("orders").files.emplace_back("/fixed/other");
    options.coalesce_fragment_result = false;
    EXPECT_FALSE(compile(joined(tables)).native_job->fragment->coalesce_result);
    options.coalesce_fragment_result = true;
    EXPECT_FALSE(compile(joined(tables), 1).native_job->fragment->coalesce_result);
    const auto plan = compile(joined(tables));
    EXPECT_EQ(plan.native_job->fragment->coalesce_result, plan.result_stage);
    ASSERT_EQ(plan.native_job->fragment->writers.size(), 2u);
    ASSERT_EQ(plan.native_job->stages.back().parents.size(), 2u);
    const auto &read = plan.stages.back().shuffle_reads.at(0);
    ASSERT_EQ(read.inputs.size(), 2u);
    EXPECT_NE(read.inputs[0].exchange, read.inputs[1].exchange);
    EXPECT_FALSE(compile(joined_group(tables, GroupBy::Customer)).native_job->fragment->coalesce_result);
    EXPECT_FALSE(compile(joined_group(tables, GroupBy::Region)).native_job->fragment->coalesce_result);
    options.join_strategy = JoinStrategy::BroadcastRight;
    EXPECT_FALSE(compile(joined(tables)).native_job->fragment->coalesce_result);
}

TEST_F(NativeReadComparison, GroupedJobChecksPublicNullabilityAndDistinguishesInputOrdinalFromPort) {
    auto table = pinned_file("/fixed/a.parquet");
    table.files.emplace_back("/fixed/b.parquet");
    const TableCatalog fixed{{"t", table}};
    auto query = grouped(table);
    auto &block = query.native_blocks.front();
    query.relational->relations.front().id = 9;
    block.inputs.front().source = 9;
    const auto compiled = application->compile_fragment_job(query, fixed, 4, [] {});
    ASSERT_EQ(compiled.stages.size(), 2u);
    EXPECT_EQ(compiled.stages.front().tasks.at(0).input_ports.at(0).port, 9u);
    EXPECT_EQ(compiled.stages.front().exchanges.at(0).single_key(), 17u);
    for (auto &field : block.output_schema) {
        SCOPED_TRACE(field.name);
        field.nullable = !field.nullable;
        EXPECT_FALSE(application->is_fragment_candidate(query, fixed, 4, {}, {}));
        field.nullable = !field.nullable;
    }
}

TEST_F(NativeReadComparison, GroupedJobKeepsPackedInputLocalAndChecksBoundAggregateSignatures) {
    auto table = pinned_file("/fixed/a.parquet");
    table.files.emplace_back("/fixed/b.parquet");
    for (const auto &file : table.files) {
        auto &stats = table.file_statistics[file.string()];
        stats.rows = 2;
        stats.data_bytes = 4;
    }
    NativePlanningOptions options;
    options.source_partition_bytes = 10;
    options.source_file_open_cost_bytes = 1;
    const TableCatalog fixed{{"t", table}};
    auto query = grouped(table);
    auto &block = query.native_blocks.front();
    test::query_outputs(query, {{"s", block.projections.at(2).expression}, {"key", block.groups.front()},
        {"c", block.projections.at(1).expression}});
    const auto compiled = application->compile_fragment_job(query, fixed, 1, [] {}, false, options);
    ASSERT_EQ(compiled.stages.size(), 1u);
    ASSERT_EQ(compiled.stages.front().tasks.size(), 1u);
    EXPECT_EQ(compiled.stages.front().tasks.front().inputs.size(), 2u);
    EXPECT_TRUE(compiled.stages.front().exchanges.empty());
    EXPECT_TRUE(compiled.native_job->fragment->writers.empty());
    const auto schema = result_schema(compiled);
    EXPECT_EQ(schema.front().name, "s");
    EXPECT_THROW(application->compile_fragment_job(query, fixed, 1, [] {}, true), std::invalid_argument);
    block.aggregates.at(1).distinct = true;
    EXPECT_FALSE(application->is_fragment_candidate(query, fixed, 1, options, {}));
    block.aggregates.at(1).distinct = false;
    block.having = comparison_expression(">", block.projections.at(2).expression, integer_expression(0));
    EXPECT_FALSE(application->is_fragment_candidate(query, fixed, 1, options, {}));
    block.having.reset();
    block.groups.clear();
    test::query_outputs(query, {{"n", test::aggregate_reference({LogicalTypeId::BigInt}, 1, false)},
        {"s", test::aggregate_reference({LogicalTypeId::Decimal, 38, 0}, 2)}});
    EXPECT_FALSE(application->is_fragment_candidate(query, fixed, 1, options, {}));
}

TEST_F(NativeReadComparison, FragmentBindingRejectsSwappedProofEvenForEqualPlans) {
    const auto table = pinned_file("/fixed/a.parquet");
    auto first = fragment_job(table);
    std::shared_ptr<const ExecutionPlanValidation> other;
    PlanValidationReuse reuse;
    validate_plan_reusing(first, {}, other, reuse);
    ASSERT_NE(first.validation, other);
    ASSERT_TRUE(execution_plan_matches_validation(first, other));
    first.validation = other;
    EXPECT_THROW(std::move(first).bind_execution("foreign-proof"), std::invalid_argument);
}

TEST_F(NativeReadComparison, FilteredProjectionKeepsBothAliasesAndBothFiles) {
    const TableDefinition table({"/fixed/a.parquet", "/fixed/b.parquet"}, fields);
    compare(table, {"file:///fixed/a.parquet", "file:///fixed/b.parquet"}, expected);
}

TEST_F(NativeReadComparison, RepeatedFileOccurrenceIsNotDeduplicated) {
    const TableDefinition table({"/fixed/a.parquet", "/fixed/a.parquet"}, fields);
    compare(table, {"file:///fixed/a.parquet", "file:///fixed/a.parquet"}, expected);
}

TEST_F(NativeReadComparison, TypedEmptySourceKeepsTheDeclaredOutput) {
    TableDefinition table({}, fields);
    table.empty_source = true;
    compare(table, {}, expected);
}

TEST_F(NativeReadComparison, RequiredStringKeyRemainsDistinctFromNullableValues) {
    auto schema = fields;
    schema[0] = {17, "k", {LogicalTypeId::Varchar}, false};
    auto slots = expected;
    slots[0] = {1, "k", {StorageTypeId::Varchar}, false};
    const TableDefinition table({"/fixed/typed.parquet"}, schema);
    compare(table, {"file:///fixed/typed.parquet"}, slots);
}

TEST_F(NativeReadComparison, StaleFieldIdentityFailsAtSourceBinding) {
    const TableDefinition table({"/fixed/original.parquet"}, fields);
    ASSERT_NO_FATAL_FAILURE(compare(table, {"file:///fixed/original.parquet"}, expected));
    const auto query = projection(table);
    TableCatalog stale{{"t", table}};
    stale.at("t").schema.front().id = 42;
    try {
        (void)production(query, stale);
        FAIL() << "production accepted a replaced field";
    } catch (const ClusterQueryError &error) {
        EXPECT_EQ(error.sqlstate, "0A000");
        EXPECT_NE(std::string(error.what()).find("source_binding/stale_source_signature"), std::string::npos);
    }
    try {
        (void)compile_fragment_read(query, stale, *runtime, 4);
        FAIL() << "fragment compiler accepted a replaced field";
    } catch (const NativeQueryPlanningError &error) {
        EXPECT_EQ(error.phase, "source_binding");
        EXPECT_EQ(error.code, "stale_source_signature");
    }
}

// The real read manager persists its journal against a controlled catalog
// through ReadScopePeer and must revoke the same acquisition before forgetting it.
class FixedReadPeer final : public test::ReadScopePeer {
public:
    FixedReadPeer(const fs::path &journal, const TableDefinition &table) : FixedReadPeer(journal, TableCatalog{{"t", table}}) {}
    FixedReadPeer(const fs::path &journal, TableCatalog tables) : tables_(std::move(tables)) {
        open_journal(journal);
        grpc::ServerBuilder builder;
        int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(this);
        server_ = builder.BuildAndStart();
        if (!server_ || !port) throw std::runtime_error("fixed read peer did not listen");
        endpoint = {"127.0.0.1", static_cast<uint16_t>(port)};
    }
    ~FixedReadPeer() override {
        server_->Shutdown();
        server_->Wait();
    }

    std::map<std::string, std::string> catalog() const {
        std::map<std::string, std::string> names;
        for (const auto &entry : tables_) names.emplace(entry.first, "local.default." + entry.first);
        return names;
    }
    wire::MetadataBeginReadTransactionRequest acquisition(const std::string &name) {
        std::lock_guard<std::mutex> lock(mutex_);
        return requests_.at(name);
    }
    Endpoint endpoint;
    grpc::Status BeginReadTransaction(grpc::ServerContext *, const wire::MetadataBeginReadTransactionRequest *request,
            wire::MetadataRead *reply) override {
        const auto &name = request->table().name();
        const auto found = tables_.find(name);
        if (found == tables_.end()) return {grpc::StatusCode::NOT_FOUND, "unexpected fixed table"};
        const auto &table = found->second;
        const auto &version = table.snapshot.value();
        if (request->table().catalog() != "local" || request->table().ns() != "default" ||
            request->revision() != version.catalog_revision ||
            request->expected_table_id() != version.table_id || request->transaction_id().empty())
            return {grpc::StatusCode::INVALID_ARGUMENT, "unexpected fixed read"};
        std::lock_guard<std::mutex> lock(mutex_);
        requests_.emplace(name, *request);
        transactions_[name] = request->transaction_id();
        events_.push_back("begin");
        *reply->mutable_table() = request->table();
        reply->set_transaction_id(request->transaction_id());
        reply->set_table_id(version.table_id);
        reply->set_revision(version.catalog_revision);
        reply->set_metadata(version.metadata_uri);
        reply->set_snapshot(version.snapshot_id);
        for (const auto &field : table.schema) *reply->add_schema() = protobuf::to_wire(field);
        for (const auto &file : table.files) {
            reply->add_files(file.string());
            if (!table.file_statistics.empty())
                reply->add_file_bytes(table.file_statistics.at(file.string()).data_bytes);
        }
        return grpc::Status::OK;
    }
    grpc::Status CancelReadAcquisition(grpc::ServerContext *, const wire::MetadataReadTransactionRequest *request,
            wire::Empty *) override {
        finish(*request, "abort");
        return grpc::Status::OK;
    }
    grpc::Status CommitReadTransaction(grpc::ServerContext *, const wire::MetadataReadTransactionRequest *request,
            wire::Empty *) override {
        finish(*request, "commit");
        return grpc::Status::OK;
    }
    grpc::Status ForgetReadScope(grpc::ServerContext *context, const wire::ReadScopeAcknowledgement *request,
            wire::Empty *reply) override {
        wire::ReadScopeSnapshot terminal;
        auto status = ReadScopePeer::LoadReadScope(context, &request->key(), &terminal);
        if (!status.ok()) return status;
        status = ReadScopePeer::ForgetReadScope(context, request, reply);
        if (!status.ok()) return status;
        std::lock_guard<std::mutex> lock(mutex_);
        terminal_ = std::move(terminal);
        events_.push_back("forget");
        changed_.notify_all();
        return status;
    }
    void expect_no_read() {
        std::lock_guard<std::mutex> lock(mutex_);
        EXPECT_TRUE(events_.empty());
    }
    void expect_held() {
        std::lock_guard<std::mutex> lock(mutex_);
        EXPECT_EQ(events_, std::vector<std::string>(tables_.size(), "begin"));
        EXPECT_EQ(transactions_.size(), tables_.size());
    }
    void expect_released(const std::string &execution = {}, WorkerServer *worker = nullptr, bool success = false) {
        std::unique_lock<std::mutex> lock(mutex_);
        ASSERT_TRUE(changed_.wait_for(lock, std::chrono::seconds(5), [&] {
            return !events_.empty() && events_.back() == "forget";
        })) << "read not released, events " << testing::PrintToString(events_);
        std::vector<std::string> events(tables_.size(), "begin");
        events.insert(events.end(), tables_.size(), success ? "commit" : "abort");
        events.emplace_back("forget");
        EXPECT_EQ(events_, events);
        EXPECT_EQ(finished_.size(), tables_.size());
        ASSERT_EQ(size_t(terminal_.sources_size()), tables_.size());
        auto pending = transactions_;
        for (const auto &source : terminal_.sources()) {
            const auto entry = pending.find(source.table().name());
            ASSERT_NE(entry, pending.end());
            EXPECT_EQ(source.transaction_id(), entry->second);
            pending.erase(entry);
        }
        EXPECT_TRUE(pending.empty());
        EXPECT_TRUE(terminal_.has_desired());
        EXPECT_EQ(terminal_.desired(), success ? 1 : 0);
        EXPECT_TRUE(terminal_.local_drained());
        EXPECT_EQ(terminal_.query(), execution);
        EXPECT_EQ(recorded.load(), worker != nullptr);
        ASSERT_EQ(terminal_.participants_size(), worker ? 1 : 0);
        if (worker) {
            EXPECT_FALSE(execution.empty());
            const auto &participant = terminal_.participants(0);
            EXPECT_EQ(participant.endpoint(), worker->endpoint().str());
            EXPECT_EQ(participant.incarnation(), worker->incarnation());
            EXPECT_EQ(participant.worker_id(), worker->worker_id());
            EXPECT_FALSE(participant.registration().empty());
            EXPECT_TRUE(participant.closed());
        }
    }
private:
    void finish(const wire::MetadataReadTransactionRequest &request, const std::string &event) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto &table = request.table();
        const auto entry = transactions_.find(table.name());
        const bool valid = table.catalog() == "local" && table.ns() == "default" &&
            entry != transactions_.end() && entry->second == request.transaction_id() &&
            finished_.insert(table.name()).second;
        events_.push_back(valid ? event : "foreign or duplicate " + event);
    }
    const TableCatalog tables_;
    std::map<std::string, wire::MetadataBeginReadTransactionRequest> requests_;
    std::map<std::string, std::string> transactions_;
    std::set<std::string> finished_;
    std::unique_ptr<grpc::Server> server_;
    std::mutex mutex_;
    std::condition_variable changed_;
    wire::ReadScopeSnapshot terminal_;
    std::vector<std::string> events_;
};

class NativeReadExecutionComparison : public NativeReadComparison {
protected:
    using Exchanges = std::multiset<ExchangeKind>;
    fs::path root;
    std::unique_ptr<DuckDBExecutor> oracle;

    void SetUp() override {
        auto path = (fs::temp_directory_path() / "lemo-read-comparison-XXXXXX").string();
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

    // A pinned metadata read binds by field ID, even when the physical
    // names happen to match. Keep all file variants on the same schema.
    void write_input(const fs::path &path, const std::string &select, bool split = false) {
        oracle->query("COPY (" + select + ") TO " + sql_string(path.string()) +
            " (FORMAT PARQUET, FIELD_IDS {k:" + std::to_string(fields.at(0).id) +
            ", v:" + std::to_string(fields.at(1).id) + "}" + (split ? ", ROW_GROUP_SIZE 2048)" : ")"));
    }

    fs::path input(const std::string &name, const std::string &values) {
        const auto file = root / (name + ".parquet");
        write_input(file, "SELECT k::BIGINT k, v::BIGINT v FROM (VALUES " + values + ") t(k,v)");
        return file;
    }

    static DeliveredQueryResult execute(NetworkCoordinator &coordinator, CompiledQuery query,
            QueryResultDelivery delivery = QueryResultDelivery::LocalFile) {
        // Keep the Job, Result action and query-bound definition together.
        const auto validation = query.validation;
        auto definition = std::move(query).bind_execution(coordinator.query_id());
        const auto initial = definition.plan;
        auto factory = std::move(definition.result_action_factory);
        if (!factory || !definition.native_job) throw std::logic_error("missing read action or Job");
        auto action = factory->create();
        if (!action) throw std::logic_error("missing Result action");
        auto delivered = action->execute(coordinator, std::move(definition), delivery);
        EXPECT_TRUE(execution_plan_matches_validation(initial->plan(), validation));
        return delivered;
    }

    static DeliveredQueryResult execute(NetworkCoordinator &coordinator, const ExecutionPlan &plan,
            std::shared_ptr<const AdaptivePhysicalPlan> observation = {},
            QueryResultDelivery delivery = QueryResultDelivery::LocalFile) {
        const auto &id = coordinator.query_id();
        const auto encoded = encode_plan(plan, id);
        const auto restored = decode_plan(encoded, id);
        auto delivered = observation
            ? coordinator.execute_result(make_plan_snapshot(restored, id), std::move(observation), delivery)
            : coordinator.execute_result(restored, delivery);
        EXPECT_EQ(encode_plan(restored, id), encoded);
        return delivered;
    }

    // With AQE off each reducer reads one whole bucket from every parent.
    // Compare producer coordinates, since neither task order nor IDs need
    // agree between the two compilers.
    // Keep one occurrence per read port, including two reads of the same CTE.
    using Parents = std::multimap<uint32_t, const PlanStage *>;
    static void expect_bucket_inputs(const PlanStage &consumer, const Parents &parents,
            ExchangeKind kind = ExchangeKind::Hash) {
        SCOPED_TRACE(consumer.id);
        const bool gather = kind == ExchangeKind::Gather;
        const uint32_t count = gather ? 1u : 4u;
        ASSERT_EQ(consumer.tasks.size(), count);
        std::set<uint32_t> buckets;
        for (const auto &task : consumer.tasks) {
            SCOPED_TRACE(task.id);
            ASSERT_EQ(task.input_ports.size(), parents.size());
            auto remaining = parents;
            std::set<uint32_t> paired, ports, slots;
            for (const auto &port : task.input_ports) {
                ASSERT_EQ(port.kind, gather ? PartitionReadKind::Gather : PartitionReadKind::Shuffle);
                ASSERT_EQ(port.inputs.size(), 1u);
                EXPECT_TRUE(ports.insert(port.port).second);
                EXPECT_TRUE(slots.insert(port.inputs.front()).second);
                const auto &input = task.inputs.at(port.inputs.front());
                ASSERT_TRUE(input.producer && input.shuffle);
                const auto &from = *input.producer;
                const auto parent = remaining.find(from.stage_id);
                ASSERT_NE(parent, remaining.end());
                const auto &writer = *parent->second;
                remaining.erase(parent);
                ASSERT_EQ(writer.exchanges.size(), 1u);
                const auto &edge = writer.exchanges.front();
                EXPECT_EQ(edge.kind, kind);
                EXPECT_EQ(edge.buckets, count);
                EXPECT_EQ(edge.key_fields.size(), gather ? 0u : 1u);
                EXPECT_EQ(port.exchange, edge.id);
                EXPECT_EQ(from.port, edge.port);
                EXPECT_EQ(input.shuffle->map_begin, 0u);
                EXPECT_EQ(input.shuffle->map_end, writer.tasks.size());
                EXPECT_LT(from.partition, count);
                EXPECT_EQ(input.shuffle->bucket_end, from.partition + 1);
                paired.insert(from.partition);
            }
            ASSERT_EQ(paired.size(), 1u);
            buckets.insert(*paired.begin());
        }
        EXPECT_EQ(buckets.size(), count);
    }

    static void expect_shuffled_join(const ExecutionPlan &plan, size_t expected_exchanges) {
        Parents sources;
        const PlanStage *join = nullptr;
        const PlanStage *result = nullptr;
        // Two independent source writers and at most one intermediate
        // writer, each with one outgoing exchange, plus the result.
        ASSERT_EQ(plan.stages.size(), expected_exchanges + 1);
        for (const auto &stage : plan.stages) {
            ASSERT_FALSE(stage.tasks.empty());
            ASSERT_FALSE(stage.tasks.front().input_ports.empty());
            if (stage.id == plan.result_stage) {
                result = &stage;
            } else if (stage.tasks.front().input_ports.front().kind == PartitionReadKind::Source) {
                for (const auto &task : stage.tasks) {
                    ASSERT_FALSE(task.input_ports.empty());
                    for (const auto &port : task.input_ports) EXPECT_EQ(port.kind, PartitionReadKind::Source);
                }
                ASSERT_EQ(sources.count(stage.id), 0u);
                sources.emplace(stage.id, &stage);
            } else {
                ASSERT_FALSE(join);
                join = &stage;
            }
        }
        ASSERT_TRUE(result);
        ASSERT_EQ(sources.size(), 2u);
        if (join) {
            expect_bucket_inputs(*join, sources);
            expect_bucket_inputs(*result, {{join->id, join}});
        } else {
            expect_bucket_inputs(*result, sources);
        }
    }

    static void expect_local_readers(const PlanStage &result, const PlanTask &task) {
        // A single Gather import is legal when the execution region shares
        // its value locally. Follow the region's one-based node references.
        const auto &fragment = plan_native_fragment(result, task);
        ASSERT_TRUE(is_native_region(fragment));
        const auto region = decode_native_region(fragment);
        std::vector<uint32_t> paths(region.nodes.size() + 1);
        size_t imports = 0;
        uint32_t owner = 0, references = 0;
        for (size_t i = 0; i < region.nodes.size(); ++i) {
            const auto &node = region.nodes[i];
            std::set<uint32_t> ports;
            for (const auto &input : node.inputs) {
                ASSERT_TRUE(ports.insert(input.port).second);
                ASSERT_TRUE(input.nodes.empty());
                if (input.external) {
                    EXPECT_EQ(input.external, task.input_ports.front().port);
                    ++imports;
                    ++paths[i + 1];
                } else {
                    ASSERT_GT(input.node, 0u);
                    ASSERT_LE(input.node, i);
                    if (input.node == owner) ++references;
                    paths[i + 1] += paths[input.node];
                }
            }
            if (node.shared) {
                EXPECT_EQ(paths[i + 1], 1u);
                ASSERT_EQ(owner, 0u);
                owner = static_cast<uint32_t>(i + 1);
            }
        }
        EXPECT_EQ(imports, 1u);
        EXPECT_EQ(references, 2u);
        ASSERT_EQ(region.outputs.size(), 1u);
        EXPECT_EQ(paths.at(region.outputs.front().node), 2u);
    }

    static void expect_shared_join(const ExecutionPlan &plan, ExchangeKind kind) {
        ASSERT_EQ(plan.stages.size(), 2u);
        const bool result_first = plan.stages.front().id == plan.result_stage;
        const auto &result = result_first ? plan.stages.front() : plan.stages.back();
        const auto &writer = result_first ? plan.stages.back() : plan.stages.front();
        ASSERT_EQ(result.id, plan.result_stage);
        ASSERT_NE(writer.id, result.id);
        ASSERT_FALSE(writer.tasks.empty());
        for (const auto &task : writer.tasks) {
            ASSERT_FALSE(task.input_ports.empty());
            for (const auto &port : task.input_ports) EXPECT_EQ(port.kind, PartitionReadKind::Source);
        }
        ASSERT_FALSE(result.tasks.empty());
        Parents reads{{writer.id, &writer}};
        const auto &first = result.tasks.front();
        if (kind == ExchangeKind::Gather && first.input_ports.size() == 1) {
            expect_local_readers(result, first);
        } else {
            reads.emplace(writer.id, &writer);
        }
        expect_bucket_inputs(result, reads, kind);
    }

    // Metadata requests carry the installed bucket intervals. Multiple RPCs
    // can page or repeat one read, so compare ranges and block identities.
    struct JoinTrace {
        std::mutex mutex;
        std::vector<std::pair<RemoteShuffleRead, ShuffleMetadataPage>> pages;

        void record(const RemoteShuffleRead &read, const ShuffleMetadataPage &page) {
            std::lock_guard<std::mutex> lock(mutex);
            pages.emplace_back(read, page);
        }

        void expect_reads(const ExecutionPlan &initial, bool merged) {
            std::lock_guard<std::mutex> lock(mutex);
            using Interval = std::pair<uint32_t, uint32_t>;
            using Block = std::tuple<uint32_t, uint32_t, uint32_t>; // stage, map, bucket
            std::map<uint32_t, std::set<Interval>> expected, actual;
            std::map<uint32_t, std::set<std::string>> snapshots;
            std::set<Block> expected_blocks, blocks;
            std::map<uint32_t, const PlanStage *> writers;
            for (const auto &stage : initial.stages) {
                if (stage.id == initial.result_stage) continue;
                ASSERT_EQ(stage.tasks.size(), 2u);
                ASSERT_EQ(stage.exchanges.size(), 1u);
                writers.emplace(stage.id, &stage);
                const uint32_t width = merged ? 4 : 1;
                for (uint32_t begin = 0; begin < 4; begin += width)
                    expected[stage.id].emplace(begin, begin + width);
                for (const auto &task : stage.tasks) for (uint32_t bucket = 0; bucket < 4; ++bucket)
                    expected_blocks.emplace(stage.id, task.id, bucket);
            }
            ASSERT_EQ(writers.size(), 2u);
            for (const auto &[read, page] : pages) {
                const auto found = writers.find(read.stage);
                ASSERT_NE(found, writers.end());
                const auto &writer = *found->second;
                const auto &edge = writer.exchanges.front();
                EXPECT_FALSE(read.broadcast);
                EXPECT_EQ(read.exchange, edge.id);
                EXPECT_EQ(read.port, edge.port);
                EXPECT_EQ(read.map_begin, 0u);
                EXPECT_EQ(read.map_end, writer.tasks.size());
                EXPECT_EQ(page.total, writer.tasks.size() * (read.bucket_end - read.bucket_begin));
                EXPECT_FALSE(page.snapshot.empty());
                EXPECT_EQ(page.snapshot, read.snapshot);
                snapshots[read.stage].insert(read.snapshot);
                actual[read.stage].emplace(read.bucket_begin, read.bucket_end);
                for (const auto &block : page.blocks) {
                    const auto &id = block.identity;
                    EXPECT_EQ(id.snapshot, read.snapshot);
                    EXPECT_EQ(id.producer.stage_id, read.stage);
                    EXPECT_EQ(id.producer.attempt_id, 0u);
                    EXPECT_EQ(id.port, edge.port);
                    EXPECT_GE(id.bucket, read.bucket_begin);
                    EXPECT_LT(id.bucket, read.bucket_end);
                    blocks.emplace(id.producer.stage_id, id.producer.task_id, id.bucket);
                }
            }
            EXPECT_EQ(actual, expected);
            EXPECT_EQ(blocks, expected_blocks);
            for (const auto &entry : snapshots) EXPECT_EQ(entry.second.size(), 1u);
        }
    };

    template<class Plan>
    void expect_execution(const std::string &name, const Plan &plan, const Exchanges &exchanges,
            const std::string &expected_rows, std::optional<JoinRead> mode, uint32_t hash_buckets = 4) {
        SCOPED_TRACE(name);
        const bool adaptive = mode && *mode != JoinRead::Fixed;
        const bool merged = mode == JoinRead::Coalesced;
        // Only the unstarted Result may shrink. Every writer must retain
        // its own compiler's original map IDs.
        using Task = std::pair<uint32_t, uint32_t>;
        std::multiset<Task> planned, selected;
        Exchanges actual_exchanges;
        for (const auto &stage : plan.stages) {
            for (const auto &exchange : stage.exchanges) {
                actual_exchanges.insert(exchange.kind);
                if (exchange.kind == ExchangeKind::Hash) EXPECT_EQ(exchange.buckets, hash_buckets);
                if (exchange.kind == ExchangeKind::Broadcast) EXPECT_EQ(exchange.buckets, 1u);
            }
            if (merged && stage.id == plan.result_stage) {
                planned.emplace(stage.id, 0u);
            } else {
                for (const auto &task : stage.tasks) planned.emplace(stage.id, task.id);
            }
        }
        EXPECT_EQ(actual_exchanges, exchanges);
        ASSERT_FALSE(planned.empty());

        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / (name + "-worker"));
        worker.start();
        NetworkOptions options;
        options.aqe_enabled = adaptive;
        options.aqe_rules.coalesce = merged;
        options.aqe_rules.broadcast = false;
        options.aqe_rules.skew = false;
        options.aqe_rules.coalesce_min_bytes = 1024 * 1024;
        JoinTrace trace;
        bool source_controls = false;
        auto observe = [&](const RemoteShuffleRead &read, const ShuffleMetadataPage &page) {
            if (mode) trace.record(read, page);
        };
        test::RegisteredCoordinator coordinator(root / (name + "-job"), {worker.endpoint()}, options, {}, {}, observe);
        if (mode) coordinator.attach_observed_materialization([&](AdaptiveMaterializationObserver &owner, const auto &) {
            source_controls |= owner.source_controls_replanning();
        });
        const auto delivered = execute(coordinator, plan);
        for (const auto &attempt : coordinator.attempts()) {
            if (mode) EXPECT_EQ(attempt.identity.attempt_id, 0u);
            if (attempt.state == "selected") selected.emplace(attempt.identity.stage_id, attempt.identity.task_id);
        }
        EXPECT_EQ(selected, planned);
        if (mode) {
            EXPECT_EQ(source_controls, (adaptive && std::is_same_v<Plan, CompiledQuery>));
            trace.expect_reads(plan, merged);
        }
        expect_rows(delivered, expected_rows);
    }

    void expect_rows(const DeliveredQueryResult &delivered, const std::string &expected_rows) {
        ASSERT_TRUE(fs::is_regular_file(delivered.artifact));
        const auto actual = "SELECT * FROM read_parquet(" + sql_string(delivered.artifact.string()) + ")";
        // Separate differences identify both missing rows and extra copies.
        EXPECT_EQ(oracle->query(expected_rows + " EXCEPT ALL " + actual).rows, 0u) << "missing rows";
        EXPECT_EQ(oracle->query(actual + " EXCEPT ALL " + expected_rows).rows, 0u) << "extra rows";
    }

    // Observe the actual LoggingListener without replacing the compilation
    // captured by either Result action. The bare EP has no listener.
    static void expect_execution_history(const fs::path &path, const std::vector<TaskIdentity> &outputs,
            uint64_t result_round, size_t completions,
            const std::string &definition, const std::optional<std::string> &publication,
            std::optional<bool> listener_failure = {}, size_t completed_before_registration = 0,
            size_t broadcast_rounds = 0, size_t build_tasks = 2) {
        ASSERT_FALSE(outputs.empty());
        drain_logging();
        std::ifstream history(path);
        ASSERT_TRUE(history.is_open());
        std::vector<std::string> events, collections;
        std::vector<std::string> receipts;
        size_t terminal_attempts = 0;
        for (std::string line; std::getline(history, line);) {
            if (listener_failure.has_value() && line.find(R"("event":"attempt_state")") != std::string::npos) {
                ++terminal_attempts;
                EXPECT_NE(line.find(R"("state":"selected")"), std::string::npos) << line;
            } else if (line.find(R"("event":"stage_state")") != std::string::npos &&
                line.find(R"("state":"completed")") != std::string::npos) {
                events.emplace_back("stage_completed");
            } else if (line.find(R"("component":"native_job")") != std::string::npos) {
                const std::string key = R"("event":")";
                const auto pos = line.find(key);
                ASSERT_NE(pos, std::string::npos) << line;
                const auto start = pos + key.size();
                const auto event = line.substr(start, line.find('"', start) - start);
                if (event.find("native_broadcast_") == 0) {
                    collections.push_back(event);
                    const auto field = event == "native_broadcast_build_selected" ? "query" : "query_id";
                    EXPECT_NE(line.find(std::string("\"") + field + "\":\"" + outputs.front().query_id +
                        "\""), std::string::npos) << line;
                    continue;
                }
                if (event == "native_job_registered" && broadcast_rounds)
                    EXPECT_EQ(collections.size(), build_tasks + 2);
                events.push_back(event);
                if (events.back() == "native_job_task_succeeded") receipts.push_back(line);
            } else {
                continue;
            }
            EXPECT_NE(line.find("\"query_id\":\"" + outputs.front().query_id + "\""), std::string::npos) << line;
        }
        ASSERT_TRUE(history.eof());
        std::vector<std::string> expected_collections;
        for (size_t round = 0; round < broadcast_rounds; ++round) {
            expected_collections.push_back("native_broadcast_job_registered");
            expected_collections.insert(expected_collections.end(), build_tasks, "native_broadcast_build_selected");
            expected_collections.push_back("native_broadcast_job_completed");
        }
        EXPECT_EQ(collections, expected_collections);
        std::vector<std::string> expected_events(completions, "stage_completed");
        if (definition.empty()) {
            EXPECT_EQ(events, expected_events);
            return;
        }
        // No partition notification until the final selection is published.
        // JobEnd precedes only the last partition callback.
        ASSERT_LE(completed_before_registration, completions);
        expected_events.insert(expected_events.begin() + completed_before_registration, "native_job_registered");
        if (listener_failure.has_value()) {
            EXPECT_EQ(terminal_attempts, 1u);
            // The injected listener records its own receipt instead of logging it.
            expected_events.emplace_back("native_job_succeeded");
            if (*listener_failure) expected_events.emplace_back("native_job_action_failed");
            expected_events.emplace_back("native_job_closed");
            EXPECT_EQ(events, expected_events);
            return;
        }
        if (!publication) {
            expected_events.insert(expected_events.end(), {"native_job_failed", "native_job_closed_failure"});
            EXPECT_EQ(events, expected_events);
            return;
        }
        expected_events.insert(expected_events.end(), outputs.size() - 1, "native_job_task_succeeded");
        expected_events.insert(expected_events.end(), {"native_job_succeeded", "native_job_task_succeeded", "native_job_closed"});
        ASSERT_EQ(events, expected_events);
        ASSERT_EQ(receipts.size(), outputs.size());
        for (size_t i = 0; i < outputs.size(); ++i) {
            const auto &id = outputs[i];
            const auto &receipt = receipts[i];
            SCOPED_TRACE(receipt);
            EXPECT_NE(receipt.find("\"output_id\":" + std::to_string(i) + ","), std::string::npos);
            EXPECT_NE(receipt.find("\"task_id\":" + std::to_string(id.task_id) + ","), std::string::npos);
            EXPECT_NE(receipt.find("\"attempt_id\":" + std::to_string(id.attempt_id) + ","), std::string::npos);
            EXPECT_NE(receipt.find("\"stage_round\":" + std::to_string(result_round) + ","), std::string::npos);
            EXPECT_NE(receipt.find("\"definition_sha256\":\"" + definition + "\""), std::string::npos);
            EXPECT_NE(receipt.find("\"publication_sha256\":\"" + *publication + "\""), std::string::npos);
        }
    }

    void expect_empty_delivery(const CompiledQuery &compiled, const StorageSchema &schema) {
        ASSERT_TRUE(compiled.native_job && compiled.native_job->fragment);
        ASSERT_EQ(compiled.native_job->stages.size(), 1u);
        EXPECT_TRUE(compiled.native_job->stages.front().parents.empty());
        EXPECT_FALSE(compiled.native_job->fragment->coalesce_result);
        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker");
        worker.start();
        test::RegisteredWorkers workers({worker.endpoint()});
        NetworkCoordinator coordinator(root / "job", NetworkOptions{}, workers.scheduling(), workers.scheduler());
        const auto result = execute(coordinator, compiled);
        EXPECT_TRUE(coordinator.attempts().empty());
        EXPECT_TRUE(result.sealed_empty);
        EXPECT_TRUE(result.artifact.empty());
        EXPECT_TRUE(result.remote_files.empty());
        const auto receipt = fingerprint_bytes("LEMO_EMPTY_RESULT 1\n" + describe_schema(schema));
        EXPECT_EQ(result.bytes, receipt.bytes);
        EXPECT_EQ(result.sha256, receipt.sha256);
    }

    template<class Plan>
    void expect_local_delivery(const std::string &name, const Plan &plan, const std::string &expected_rows) {
        SCOPED_TRACE(name);
        ASSERT_EQ(plan.stages.size(), 1u);
        const auto &stage = plan.stages.front();
        ASSERT_EQ(stage.id, plan.result_stage);
        ASSERT_TRUE(stage.exchanges.empty());
        ASSERT_FALSE(stage.tasks.empty());
        for (const auto &task : stage.tasks) {
            ASSERT_EQ(task.input_ports.size(), 1u);
            ASSERT_EQ(task.input_ports.front().kind, PartitionReadKind::Source);
            ASSERT_FALSE(task.inputs.empty());
            ASSERT_EQ(task.input_ports.front().inputs.size(), task.inputs.size());
        }

        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / (name + "-worker"));
        worker.start();
        test::RegisteredWorkers workers({worker.endpoint()});
        NetworkOptions options;
        options.aqe_enabled = false;
        const auto history = root / (name + "-history.log");
        NetworkCoordinator coordinator(root / (name + "-job"), options, workers.scheduling(),
            workers.scheduler(), {}, AsyncLogFile(history));
        std::string definition;
        if constexpr (std::is_same_v<Plan, CompiledQuery>) {
            definition = fingerprint_bytes(encode_plan(plan, coordinator.query_id())).sha256;
        }
        const auto delivered = execute(coordinator, plan);
        const auto &attempts = coordinator.attempts();
        ASSERT_EQ(attempts.size(), stage.tasks.size());
        std::vector<TaskIdentity> ordered;
        for (const auto &task : stage.tasks) {
            const TaskIdentity id{coordinator.query_id(), stage.id, task.id, 0};
            const auto selected = std::find_if(attempts.begin(), attempts.end(),
                [&](const auto &attempt) { return attempt.identity == id; });
            ASSERT_NE(selected, attempts.end());
            ASSERT_EQ(selected->state, "selected");
            EXPECT_EQ(selected->stage_round, 1u);
            ordered.push_back(id);
        }
        EXPECT_FALSE(coordinator.request_cancel()); // Publication already won the terminal decision.
        expect_execution_history(history, ordered, 1, 1, definition, delivered.sha256);
        expect_local_file(delivered, expected_rows);
    }

    void expect_local_file(const DeliveredQueryResult &delivered, const std::string &expected_rows) {
        EXPECT_TRUE(delivered.remote_files.empty());
        EXPECT_FALSE(delivered.sealed_empty); // Even zero rows came from a real task.
        ASSERT_TRUE(fs::is_regular_file(delivered.artifact));
        const auto file = fingerprint_local_file(delivered.artifact);
        EXPECT_EQ(file.bytes, delivered.bytes);
        EXPECT_EQ(file.sha256, delivered.sha256);
        const auto schema = discover_parquet_table({delivered.artifact}).schema;
        ASSERT_EQ(schema.size(), expected.size());
        for (size_t i = 0; i < schema.size(); ++i) {
            EXPECT_EQ(schema[i].name, expected[i].name);
            EXPECT_EQ(scalar_storage_type(schema[i].type), expected[i].type);
        }
        expect_rows(delivered, expected_rows);
    }

    void compare_local_delivery(const std::string &values, const std::string &expected_rows) {
        const auto file = input("single", values);
        const TableDefinition table({file}, fields);
        const TableCatalog fixed{{"t", table}};
        const auto query = projection(table);
        const auto full = production(query, fixed);
        const auto direct = compile_fragment_read(query, fixed, *runtime, 4);
        const auto uri = "file://" + fs::absolute(file).lexically_normal().string();
        ASSERT_NO_FATAL_FAILURE(expect_projection(full, direct, {uri}, expected));
        EXPECT_NO_THROW(expect_local_delivery("production", full.query, expected_rows));
        EXPECT_NO_THROW(expect_local_delivery("fragment", direct, expected_rows));
    }

    struct RecoveryTrace {
        std::vector<std::shared_ptr<const Materialization>> completed;
        std::vector<TaskIdentity> invalidated;
    };

    // Remove one selected file only once, before the first fetch or hold.
    class LoseSelectedFile final : public AdaptiveMaterializationObserver {
    public:
        LoseSelectedFile(fs::path tasks, TaskIdentity target, uint32_t port, std::shared_ptr<RecoveryTrace> trace,
                size_t partitions = 2)
            : tasks_(std::move(tasks)), target_(std::move(target)), port_(port), trace_(std::move(trace)),
              partitions_(partitions) {}

        void completed(uint32_t stage, std::shared_ptr<const Materialization> current) override {
            if (!current || stage != target_.stage_id || current->statistics.query_id != target_.query_id ||
                current->statistics.stage_id != stage || !current->generation)
                throw std::logic_error("unexpected result materialization");
            trace_->completed.push_back(current);
            if (trace_->completed.size() != 1) return;
            const auto &selected = current->statistics.selected;
            if (selected.size() != partitions_ || std::find(selected.begin(), selected.end(), target_) == selected.end())
                throw std::logic_error("expected complete selection including loss target");
            for (const auto &block : current->blocks) {
                const auto &file = block.output;
                if (!(block.producer == target_) || file.port != port_ || !file.rows) continue;
                const auto path = tasks_ / remote_task_key(target_) / "output" / output_file_name(port_, file.partition);
                if (!file.bytes || !fs::is_regular_file(fs::symlink_status(path)) ||
                    fs::file_size(path) != file.bytes || !fs::remove(path))
                    throw std::runtime_error("cannot remove selected Worker result " + path.string());
                return;
            }
            throw std::logic_error("missing selected result port");
        }
        void invalidated(const TaskIdentity &id, const std::string &) override {
            trace_->invalidated.push_back(id);
        }
        std::optional<AdaptiveShuffleStatistics> shuffle_statistics(
                std::shared_ptr<const Materialization>, uint32_t) override { return {}; }
        void close(std::exception_ptr) override {}

    private:
        fs::path tasks_;
        TaskIdentity target_;
        uint32_t port_;
        std::shared_ptr<RecoveryTrace> trace_;
        size_t partitions_;
    };

    void compare_fragment_job(const std::string &values, const std::string &rows) {
        const auto file = input("single-fragment", values);
        const auto compiled = fragment_job(pinned_file(file));
        ASSERT_TRUE(compiled.native_job && compiled.native_job->fragment);
        ASSERT_EQ(result_schema(compiled), expected);
        ASSERT_NO_FATAL_FAILURE(expect_inputs(compiled, {"file://" + file.string()}));
        const auto &plan = static_cast<const ExecutionPlan &>(compiled);
        const auto wire = encode_plan(plan, "same-definition");
        ASSERT_NO_FATAL_FAILURE(expect_local_delivery("bare", plan, rows));
        ASSERT_NO_FATAL_FAILURE(expect_local_delivery("attached", compiled, rows));
        EXPECT_EQ(encode_plan(compiled, "same-definition"), wire);
    }

    void recover_single_fragment(const std::string &name, CompiledQuery compiled, bool attached) {
        SCOPED_TRACE(name);
        ASSERT_EQ(compiled.stages.size(), 1u);
        const auto &stage = compiled.stages.front();
        ASSERT_EQ(stage.tasks.size(), 1u);
        const auto worker_root = root / (name + "-worker");
        test::FileBackedShuffleFixture file_outputs;
        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", worker_root);
        file_outputs.restore();
        worker.start();
        test::RegisteredWorkers workers({worker.endpoint()});
        NetworkOptions options;
        options.aqe_enabled = false;
        const auto history = root / (name + "-history.log");
        NetworkCoordinator coordinator(root / (name + "-job"), options, workers.scheduling(),
            workers.scheduler(), {}, AsyncLogFile(history));
        const auto &query = coordinator.query_id();
        const TaskIdentity lost{query, stage.id, stage.tasks.front().id, 0};
        const TaskIdentity repaired{query, stage.id, lost.task_id, 1};
        const auto tasks = worker_root / "tmp" / ("session-" + worker.incarnation()) / "tasks";
        auto trace = std::make_shared<RecoveryTrace>();
        auto observation = std::make_shared<AdaptivePhysicalPlan>();
        observation->materialization_observer = [tasks, lost, port = compiled.result_port, trace](auto, auto) {
            return std::make_unique<LoseSelectedFile>(tasks, lost, port, trace, 1);
        };
        const auto &bare = static_cast<const ExecutionPlan &>(compiled);
        const auto definition = attached ? fingerprint_bytes(encode_plan(bare, query)).sha256 : std::string{};
        compiled.adaptive = observation;
        const auto delivered = attached ? execute(coordinator, compiled) : execute(coordinator, bare, observation);
        ASSERT_EQ(trace->completed.size(), 2u);
        EXPECT_EQ(trace->invalidated, std::vector<TaskIdentity>{lost});
        EXPECT_EQ(trace->completed.front()->statistics.selected, std::vector<TaskIdentity>{lost});
        EXPECT_EQ(trace->completed.back()->statistics.selected, std::vector<TaskIdentity>{repaired});
        EXPECT_GT(trace->completed.back()->generation, trace->completed.front()->generation);
        const auto &attempts = coordinator.attempts();
        ASSERT_EQ(attempts.size(), 2u);
        for (const auto &attempt : attempts) {
            const bool first = attempt.identity == lost;
            EXPECT_EQ(attempt.identity, first ? lost : repaired);
            EXPECT_EQ(attempt.stage_round, first ? 1u : 2u);
            EXPECT_EQ(attempt.state, first ? "invalidated" : "selected");
        }
        expect_execution_history(history, {repaired}, 2, 2, definition, delivered.sha256);
        expect_local_file(delivered, "SELECT * FROM (VALUES (NULL,2,2),(1,3,3),(1,3,3)) t(k,a,b)");
    }

    template<class Plan>
    void expect_result_recovery(Plan plan, const std::multiset<std::string> &files, QueryResultDelivery delivery) {
        const bool remote = delivery == QueryResultDelivery::RemotePartitions;
        ASSERT_EQ(plan.stages.size(), 1u);
        const auto &stage = plan.stages.front();
        ASSERT_EQ(stage.id, plan.result_stage);
        ASSERT_TRUE(stage.exchanges.empty());
        ASSERT_EQ(stage.tasks.size(), 2u);
        for (const auto &task : stage.tasks) ASSERT_EQ(task.inputs.size(), 1u);
        ASSERT_NO_FATAL_FAILURE(expect_inputs(plan, files));
        ASSERT_EQ(result_schema(plan), expected);

        const auto worker_root = root / "worker";
        test::FileBackedShuffleFixture file_outputs;
        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", worker_root);
        file_outputs.restore();
        worker.start();
        test::RegisteredWorkers workers({worker.endpoint()});
        NetworkOptions options;
        options.aqe_enabled = false;
        const auto history = root / "history.log";
        NetworkCoordinator coordinator(root / "job", options, workers.scheduling(), workers.scheduler(),
            {}, AsyncLogFile(history));
        const auto &query = coordinator.query_id();
        const TaskIdentity intact{query, stage.id, stage.tasks[0].id, 0};
        const TaskIdentity lost{query, stage.id, stage.tasks[1].id, 0};
        const TaskIdentity replacement{query, stage.id, lost.task_id, 1};
        const auto tasks = worker_root / "tmp" / ("session-" + worker.incarnation()) / "tasks";
        auto trace = std::make_shared<RecoveryTrace>();
        auto observation = std::make_shared<AdaptivePhysicalPlan>();
        std::string definition;
        if constexpr (std::is_same_v<Plan, CompiledQuery>) {
            definition = fingerprint_bytes(encode_plan(plan, query)).sha256;
            if (plan.adaptive) *observation = *plan.adaptive;
            ASSERT_FALSE(observation->materialization_observer);
            plan.adaptive = observation;
        }
        observation->materialization_observer = [tasks, lost, port = plan.result_port, trace](auto, auto) {
            return std::make_unique<LoseSelectedFile>(tasks, lost, port, trace);
        };
        const auto delivered = [&] {
            if constexpr (std::is_same_v<Plan, CompiledQuery>) return execute(coordinator, plan, delivery);
            else return execute(coordinator, plan, observation, delivery);
        }();

        ASSERT_EQ(trace->completed.size(), 2u);
        EXPECT_EQ(trace->invalidated, std::vector<TaskIdentity>{lost});
        const auto &first = *trace->completed.front();
        const auto &last = *trace->completed.back();
        EXPECT_GT(last.generation, first.generation);
        EXPECT_EQ(last.statistics.plan_sha256, first.statistics.plan_sha256);
        const std::vector<TaskIdentity> original{intact, lost}, final_outputs{intact, replacement};
        const auto &before = first.statistics.selected;
        const auto &after = last.statistics.selected;
        EXPECT_TRUE(std::is_permutation(before.begin(), before.end(), original.begin(), original.end()));
        EXPECT_TRUE(std::is_permutation(after.begin(), after.end(), final_outputs.begin(), final_outputs.end()));
        const auto &attempts = coordinator.attempts();
        ASSERT_EQ(attempts.size(), 3u);
        const auto expect_attempt = [&](const TaskIdentity &id, const char *state, uint64_t round) {
            const auto found = std::find_if(attempts.begin(), attempts.end(),
                [&](const auto &attempt) { return attempt.identity == id; });
            ASSERT_NE(found, attempts.end()) << remote_task_key(id);
            EXPECT_EQ(found->state, state);
            EXPECT_EQ(found->stage_round, round);
            if (id == lost) {
                const auto reason = remote ? "final result retention unavailable" : "final Worker output unavailable";
                EXPECT_NE(found->detail.find(reason), std::string::npos) << found->detail;
            }
        };
        expect_attempt(intact, "selected", 1);
        expect_attempt(lost, "invalidated", 1);
        expect_attempt(replacement, "selected", 2);
        // Even the untouched partition is notified against the final Stage round.
        expect_execution_history(history, final_outputs, 2, 2, definition, delivered.sha256);
        const std::string wanted = "SELECT * FROM (VALUES (NULL,2,2),(1,3,3),(1,3,3),(4,7,7)) t(k,a,b)";
        if (!remote) {
            expect_local_file(delivered, wanted);
            return;
        }

        EXPECT_TRUE(delivered.artifact.empty());
        EXPECT_FALSE(delivered.sealed_empty);
        EXPECT_FALSE(coordinator.request_cancel());
        expect_released_lease(worker, lost);
        expect_remote_files(worker, last.blocks.producers, final_outputs, delivered.bytes, delivered.sha256,
            &delivered.remote_files);
        NetworkClient client(worker.endpoint(), 3000);
        EXPECT_TRUE(client.release_results(worker.incarnation(), query));
        for (const auto &id : final_outputs) expect_released_lease(worker, id);
        if (HasFatalFailure()) return;
        const auto actual = "SELECT * FROM read_parquet([" + sql_string((root / "retained-0.parquet").string()) +
            "," + sql_string((root / "retained-1.parquet").string()) + "])";
        EXPECT_EQ(oracle->query(wanted + " EXCEPT ALL " + actual).rows, 0u) << "missing rows";
        EXPECT_EQ(oracle->query(actual + " EXCEPT ALL " + wanted).rows, 0u) << "extra rows";
    }

    void recover_projection(bool native_job, QueryResultDelivery delivery = QueryResultDelivery::LocalFile) {
        const TableDefinition table({input("first", "(NULL,2),(1,3)"), input("second", "(1,3),(4,7),(5,0)")}, fields);
        const auto query = projection(table);
        const TableCatalog fixed{{"t", table}};
        std::multiset<std::string> files;
        for (const auto &path : table.files) files.insert("file://" + fs::absolute(path).lexically_normal().string());
        if (native_job) {
            NativePlanningOptions options;
            options.source_small_file_packing = false;
            expect_result_recovery(production(query, fixed, JoinStrategy::Auto, {}, options).query, files, delivery);
        } else {
            expect_result_recovery(compile_fragment_read(query, fixed, *runtime, 4), files, delivery);
        }
    }

    static QueryStatus wait_terminal(ClusterClient &client, const std::string &id) {
        using namespace std::chrono_literals;
        const auto until = std::chrono::steady_clock::now() + 10s;
        QueryStatus status;
        while (std::chrono::steady_clock::now() < until) {
            try {
                status = client.wait_query(id, 500);
            } catch (const WorkerBusy &) {
                continue; // WaitQuery uses nonblocking registry admission.
            }
            if (status.state != "queued" && status.state != "running") return status;
        }
        throw std::runtime_error("query " + id + " did not finish: " + status.state + " " + status.message);
    }

    static std::string held_key(const TaskIdentity &id) {
        // Each result task in this fixture has exactly one output.
        return remote_task_key(id) + "-result-0-held";
    }

    static void expect_released_lease(WorkerServer &worker, const TaskIdentity &id) {
        try {
            NetworkClient(worker.endpoint(), 3000).renew_result(worker.incarnation(), held_key(id), 60000);
            FAIL() << "released partition still held: " << held_key(id);
        } catch (const std::exception &error) {
            EXPECT_NE(std::string(error.what()).find("result lease expired or unavailable"), std::string::npos)
                << error.what();
        }
    }

    static void append_remote_output(std::ostringstream &marker, WorkerServer &worker, const TaskIdentity &id,
            const FileFingerprint &digest) {
        marker << id.stage_id << ' ' << id.task_id << ' ' << id.attempt_id << " 0 "
            << std::quoted(worker.endpoint().str()) << ' ' << std::quoted(worker.incarnation()) << ' '
            << std::quoted(held_key(id)) << ' ' << digest.bytes << ' ' << std::quoted(digest.sha256) << '\n';
    }

    // Reconstruct the publication from actual selected attempts and bytes
    // fetched from the Worker. A file digest alone cannot identify this set.
    void expect_remote_files(WorkerServer &worker, const MaterializedBlocks::Producers &producers,
            const std::vector<TaskIdentity> &ordered, uint64_t bytes, const std::string &sha256,
            const std::vector<RemoteResultFile> *files = nullptr) {
        ASSERT_FALSE(ordered.empty());
        ASSERT_EQ(producers.size(), ordered.size());
        if (files) ASSERT_EQ(files->size(), ordered.size());
        NetworkClient client(worker.endpoint(), 3000);
        std::ostringstream marker;
        marker << "LEMO_REMOTE_RESULT 1\n" << std::quoted(ordered.front().query_id) << ' ' << ordered.size() << '\n';
        for (size_t i = 0; i < ordered.size(); ++i) {
            const auto &id = ordered[i];
            const auto found = std::find_if(producers.begin(), producers.end(),
                [&](const auto &item) { return item && item->identity == id; });
            ASSERT_NE(found, producers.end());
            ASSERT_EQ((*found)->outputs.size(), 1u);
            const auto &output = (*found)->outputs.front();
            ASSERT_GT(output.bytes, 0u);
            const auto key = held_key(id);
            SCOPED_TRACE(key);
            client.renew_result(worker.incarnation(), key, 60000);
            const auto path = root / ("retained-" + std::to_string(i) + ".parquet");
            client.download(key, output.bytes, path);
            const auto digest = fingerprint_local_file(path);
            EXPECT_EQ(digest.bytes, output.bytes);
            append_remote_output(marker, worker, id, digest);
            if (files) {
                const auto &file = files->at(i);
                EXPECT_EQ(file.identity, id);
                EXPECT_EQ(file.output, 0u);
                EXPECT_EQ(file.owner.str(), worker.endpoint().str());
                EXPECT_EQ(file.archive_worker, worker.worker_id());
                EXPECT_EQ(file.incarnation, worker.incarnation());
                EXPECT_EQ(file.key, key);
                EXPECT_EQ(file.bytes, digest.bytes);
                EXPECT_EQ(file.sha256, digest.sha256);
            }
        }
        const auto manifest = fingerprint_bytes(marker.str());
        EXPECT_EQ(bytes, manifest.bytes);
        EXPECT_EQ(sha256, manifest.sha256);
    }

    enum class PublicationCase { CancelSelected, CancelPublished, ThrowOnSuccess, RemoteRows, RemoteFiltered,
        FailAfterDelivery, RemoteRetry };

    struct PublicationTrace {
        std::promise<void> reached, resume, retired;
        std::shared_future<void> release = resume.get_future().share();
        bool timed_out = false;
        size_t expected_tasks = 1;
        execution::metric::SQLMetric::Ptr counter;
        std::vector<int64_t> counts;
        size_t completions = 0, closes = 0, invalidations = 0, notifications = 0;
        std::exception_ptr error;
        TaskIdentity selected;
        std::shared_ptr<const Materialization> selection;
        std::optional<DeliveredQueryResult> delivered;
        std::shared_ptr<RecoveryTrace> recovery;
        fs::path tasks;
        uint32_t result_port = 0;
        std::string definition;

        void pause() {
            reached.set_value();
            timed_out = release.wait_for(std::chrono::seconds(10)) != std::future_status::ready;
        }
    };

    struct Resume {
        PublicationTrace &trace;
        ~Resume() { trace.resume.set_value(); }
    };

    class PublicationObserver final : public AdaptiveMaterializationObserver {
    public:
        PublicationObserver(std::shared_ptr<PublicationTrace> trace, PublicationCase scenario)
            : trace_(std::move(trace)), scenario_(scenario) {}
        void completed(uint32_t stage, std::shared_ptr<const Materialization> current) override {
            if (!current || current->statistics.stage_id != stage ||
                current->statistics.selected.size() != trace_->expected_tasks)
                throw std::logic_error("unexpected selected result count");
            ++trace_->completions;
            if (trace_->counter) trace_->counts.push_back(trace_->counter->value());
            const auto &selected = current->statistics.selected;
            trace_->selected = *std::max_element(selected.begin(), selected.end(),
                [](const auto &a, const auto &b) { return a.task_id < b.task_id; });
            trace_->selection = std::move(current);
            if (scenario_ == PublicationCase::RemoteRetry) {
                if (!loss_) {
                    trace_->recovery = std::make_shared<RecoveryTrace>();
                    loss_ = std::make_unique<LoseSelectedFile>(trace_->tasks, trace_->selected,
                        trace_->result_port, trace_->recovery, trace_->expected_tasks);
                }
                loss_->completed(stage, trace_->selection);
            }
            if (scenario_ == PublicationCase::CancelSelected) trace_->pause();
        }
        void invalidated(const TaskIdentity &id, const std::string &reason) override {
            ++trace_->invalidations;
            if (loss_) loss_->invalidated(id, reason);
        }
        std::optional<AdaptiveShuffleStatistics> shuffle_statistics(
                std::shared_ptr<const Materialization>, uint32_t) override { return {}; }
        void close(std::exception_ptr error) override {
            ++trace_->closes;
            trace_->error = error;
            // Coordinator has committed the file, but QueryService is still executing.
            if (!error && scenario_ == PublicationCase::CancelPublished) trace_->pause();
        }

    private:
        std::shared_ptr<PublicationTrace> trace_;
        PublicationCase scenario_;
        std::unique_ptr<LoseSelectedFile> loss_;
    };

    // QueryService makes the terminal state visible before invoking read_published.
    // Wait for its last owner to retire, including on cancellation or a callback throw.
    struct ServiceNotification {
        std::shared_ptr<PublicationTrace> trace;
        explicit ServiceNotification(std::shared_ptr<PublicationTrace> state) : trace(std::move(state)) {}
        ~ServiceNotification() { trace->retired.set_value(); }
    };

    static void expect_no_cursor(ClusterClient &client, const std::string &id) {
        try {
            client.open_result(id, "unpublished-reader", {});
            FAIL() << "unpublished result was readable";
        } catch (const std::exception &error) {
            EXPECT_NE(std::string(error.what()).find("typed result not ready"), std::string::npos) << error.what();
        }
    }

    static fs::path published_file(const fs::path &directory, const std::string &id) {
        for (const auto &entry : fs::directory_iterator(directory / "tmp")) {
            if (!entry.is_directory()) continue;
            const auto file = entry.path() / id / "result.parquet";
            if (fs::is_regular_file(file)) return file;
        }
        return {};
    }

    static void expect_service_history(const fs::path &path, const std::string &id,
            const std::string &execution, const std::string &terminal) {
        drain_logging();
        std::ifstream history(path);
        ASSERT_TRUE(history.is_open());
        size_t cancellations = 0, terminals = 0, releases = 0;
        for (std::string line; std::getline(history, line);) {
            if (line.find("\"request_id\":\"" + id + "\"") == std::string::npos) continue;
            if (line.find(R"("event":"query_cancel_requested")") != std::string::npos) {
                EXPECT_EQ(terminals, 0u);
                ++cancellations;
            } else if (line.find(R"("event":"query_state")") != std::string::npos &&
                    line.find(R"("finished_ms":)") != std::string::npos) {
                EXPECT_NE(line.find("\"state\":\"" + terminal + "\""),
                    std::string::npos) << line;
                ++terminals;
            } else if (line.find(R"("event":"query_released")") != std::string::npos) {
                EXPECT_EQ(terminals, 1u);
                ++releases;
            } else continue;
            EXPECT_NE(line.find("\"query_id\":\"" + execution + "\""), std::string::npos) << line;
        }
        EXPECT_TRUE(history.eof());
        EXPECT_EQ(cancellations, terminal == "cancelled" ? 1u : 0u);
        EXPECT_EQ(terminals, 1u);
        EXPECT_EQ(releases, 1u);
    }

    enum class CursorShape { Projection, Group, Join, RegionTotals, SharedJoin, SharedGroups };
    void expect_published_cursor(ClusterClient &client, const std::string &id, const wire::QueryArtifact &artifact,
            bool filtered = false, const std::string &cursor = "published-reader", bool ordered = false,
            CursorShape shape = CursorShape::Projection, const std::vector<ResultRow> &group_rows = {}) {
        const bool groups = shape == CursorShape::Group;
        const bool join = shape == CursorShape::Join;
        const bool totals = shape == CursorShape::RegionTotals;
        const bool aliases = shape == CursorShape::SharedJoin;
        const bool branches = shape == CursorShape::SharedGroups;
        const bool pair = join || totals || aliases || branches;
        ASSERT_EQ(artifact.state(), "succeeded") << artifact.detail();
        ASSERT_FALSE(artifact.key().empty());
        EXPECT_GT(artifact.bytes(), 0u);
        EXPECT_EQ(artifact.sha256().size(), 64u);
        EXPECT_FALSE(artifact.sealed_empty());
        const auto descriptor = client.open_result(id, cursor, {2, 4096});
        EXPECT_EQ(descriptor.token, artifact.key());
        ASSERT_EQ(descriptor.schema.size(), pair ? 2u : expected.size());
        const std::vector<std::string> names{"k", "n", "total"};
        const std::vector<std::string> columns = aliases ? std::vector<std::string>{"a", "b"} :
            branches ? std::vector<std::string>{"k", "n"} : totals ?
            std::vector<std::string>{"region", "total"} : std::vector<std::string>{"amount", "region"};
        for (size_t i = 0; i < descriptor.schema.size(); ++i) {
            EXPECT_EQ(descriptor.schema[i].name, pair ? columns.at(i) : groups ? names.at(i) : expected[i].name);
            const LogicalType type = (groups && i == 2) || (totals && i == 1) ? LogicalType{LogicalTypeId::Decimal, 38, 0} :
                LogicalType{LogicalTypeId::BigInt};
            EXPECT_EQ(descriptor.schema[i].type, type);
        }
        std::vector<ResultRow> rows;
        protobuf::ResultBatchDecoder decoder;
        bool done = false;
        while (!done) {
            ASSERT_LT(decoder.sequence(), join ? 8u : 5u) << "small result must reach EOF";
            const auto reply = client.fetch_batch(id, cursor, decoder.sequence());
            ASSERT_TRUE(reply.has_batch());
            const auto batch = decoder.consume(reply.batch(), descriptor.limits, descriptor.schema.size());
            ASSERT_TRUE(batch);
            rows.insert(rows.end(), batch->rows.begin(), batch->rows.end());
            done = batch->end;
        }
        client.close_result(id, cursor);
        const auto wanted = !group_rows.empty() ? group_rows : aliases ?
            std::vector<ResultRow>{{"5", "5"}, {"5", "7"}, {"7", "5"}, {"7", "7"}, {"4", "4"}} :
            branches ?
            std::vector<ResultRow>{{"1", "1"}, {"1", "2"}, {"2", "1"}, {std::nullopt, "1"}, {std::nullopt, "1"}} :
            totals ? std::vector<ResultRow>{{"10", "27"}, {"20", "3"}} :
            join ?
            std::vector<ResultRow>{{"5", "10"}, {"5", "10"}, {"7", "10"}, {"7", "10"}, {"3", "20"}} :
            groups ?
            std::vector<ResultRow>{{"1", "3", "4"}, {"2", "1", std::nullopt}, {std::nullopt, "2", "12"}} :
            std::vector<ResultRow>{{std::nullopt, "2", "2"}, {"1", "3", "3"}, {"1", "3", "3"}};
        if (filtered) EXPECT_TRUE(rows.empty());
        else if (ordered) EXPECT_EQ(rows, wanted);
        else EXPECT_TRUE(std::is_permutation(rows.begin(), rows.end(), wanted.begin(), wanted.end()));
    }

    static void wait_registered(WorkerServer &worker) {
        using namespace std::chrono_literals;
        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (worker.inventory_value().installed_registration.empty()) {
            ASSERT_LT(std::chrono::steady_clock::now(), deadline) << "service Worker registration";
            std::this_thread::sleep_for(10ms);
        }
    }

    static void observe_materialization(CompiledQuery &compiled, const std::shared_ptr<PublicationTrace> &trace,
            PublicationCase scenario) {
        auto policy = std::make_shared<AdaptivePhysicalPlan>();
        if (compiled.adaptive) *policy = *compiled.adaptive;
        if (policy->materialization_observer)
            throw std::logic_error("publication comparison would replace a source callback");
        policy->materialization_observer = [trace, scenario, native_job = bool(compiled.native_job)](auto snapshot, auto) {
            if (native_job) trace->definition = snapshot->sha256();
            return std::make_unique<PublicationObserver>(trace, scenario);
        };
        compiled.adaptive = std::move(policy);
    }

    static void observe_publication(CompiledQuery &compiled, const std::shared_ptr<PublicationTrace> &trace,
            PublicationCase scenario) {
        observe_materialization(compiled, trace, scenario);
        if (compiled.read_published) throw std::logic_error("unexpected read publication callback");
        compiled.read_published = [owner = std::make_shared<ServiceNotification>(trace), scenario] {
            ++owner->trace->notifications;
            if (scenario == PublicationCase::ThrowOnSuccess)
                throw std::runtime_error("injected read publication callback failure");
        };
    }

    void compare_publication(bool native_job, PublicationCase scenario) {
        using namespace std::chrono_literals;
        const bool filtered = scenario == PublicationCase::RemoteFiltered;
        const bool remote = filtered || scenario == PublicationCase::RemoteRows;
        const TableDefinition table({input("source", filtered ? "(1,0),(2,NULL)" : "(NULL,2),(1,3),(1,3),(4,0)")}, fields);
        const auto query = projection(table);
        const TableCatalog fixed{{"t", table}};
        auto trace = std::make_shared<PublicationTrace>();
        auto reached = trace->reached.get_future();
        auto retired = trace->retired.get_future();
        const auto resolve = [&](const NativeQuery &plan, uint32_t partitions, const std::string &principal,
                const PlanningCheck &check) -> CompiledQuery {
            check();
            auto compiled = native_job ? production(plan, fixed).query :
                CompiledQuery(compile_fragment_read(plan, fixed, *runtime, partitions));
            if (partitions != 4 || compiled.stages.size() != 1 || compiled.stages.front().tasks.size() != 1 ||
                !compiled.stages.front().exchanges.empty() || bool(compiled.native_job) != native_job ||
                bool(compiled.result_action_factory) != native_job)
                throw std::logic_error("unexpected service publication plan");
            if (principal != "followup") observe_publication(compiled, trace, scenario);
            return compiled;
        };

        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker");
        worker.start();
        NetworkOptions options;
        options.aqe_enabled = false;
        const auto directory = root / "service";
        ClusterQueryService service({"127.0.0.1", 0}, "127.0.0.1", directory, options, 60000, resolve);
        WorkerRegistration membership(service.endpoint(), worker, 50);
        ASSERT_NO_FATAL_FAILURE(wait_registered(worker));
        ClusterClient client(service.endpoint(), 3000);
        const bool cancelled = scenario == PublicationCase::CancelSelected;
        const auto id = client.submit_plan(4, "reader", query, remote);
        std::optional<FileFingerprint> committed;
        if (cancelled || scenario == PublicationCase::CancelPublished) {
            Resume resume{*trace};
            ASSERT_EQ(reached.wait_for(10s), std::future_status::ready)
                << "publication gate not reached: " << client.query_artifact(id).detail();
            const auto pending = client.query_artifact(id);
            EXPECT_EQ(pending.state(), "running");
            EXPECT_TRUE(pending.key().empty());
            const auto file = published_file(directory, id);
            ASSERT_EQ(file.empty(), cancelled);
            if (!cancelled) committed = fingerprint_local_file(file);
            ASSERT_NO_FATAL_FAILURE(expect_no_cursor(client, id));
            EXPECT_EQ(client.cancel_query(id), cancelled);
        }
        const auto status = wait_terminal(client, id);
        ASSERT_EQ(status.id, id);
        ASSERT_EQ(status.state, cancelled ? "cancelled" : "succeeded") << status.message;
        EXPECT_EQ(status.phase, cancelled ? "execution" : "result");
        EXPECT_EQ(status.sqlstate, cancelled ? "57014" : "");
        ASSERT_EQ(retired.wait_for(5s), std::future_status::ready) << "service retained its success callback";
        EXPECT_FALSE(trace->timed_out);
        EXPECT_EQ(trace->completions, 1u);
        EXPECT_EQ(trace->invalidations, 0u);
        EXPECT_EQ(trace->closes, 1u);
        EXPECT_EQ(bool(trace->error), cancelled);
        EXPECT_EQ(trace->notifications, cancelled ? 0u : 1u);
        EXPECT_EQ(trace->definition.empty(), !native_job);
        EXPECT_FALSE(client.cancel_query(id));

        const auto artifact = client.query_artifact(id);
        const auto history = directory / "logs" / "query-history.log";
        if (cancelled) {
            EXPECT_EQ(artifact.state(), "cancelled");
            ASSERT_NO_FATAL_FAILURE(expect_no_cursor(client, id));
            EXPECT_TRUE(artifact.key().empty());
            EXPECT_TRUE(artifact.sha256().empty());
            EXPECT_EQ(artifact.bytes(), 0u);
            EXPECT_FALSE(artifact.sealed_empty());
            EXPECT_TRUE(published_file(directory, id).empty());
            expect_execution_history(history, {trace->selected}, 1, 1, trace->definition, std::nullopt);
        } else {
            if (committed) {
                EXPECT_EQ(artifact.bytes(), committed->bytes);
                EXPECT_EQ(artifact.sha256(), committed->sha256);
            }
            expect_execution_history(history, {trace->selected}, 1, 1, trace->definition, artifact.sha256());
            if (remote) {
                EXPECT_TRUE(published_file(directory, id).empty());
                ASSERT_TRUE(trace->selection);
                ASSERT_NO_FATAL_FAILURE(expect_remote_files(worker, trace->selection->blocks.producers, {trace->selected},
                    artifact.bytes(), artifact.sha256()));
            }
            ASSERT_NO_FATAL_FAILURE(expect_published_cursor(client, id, artifact, filtered));
            if (remote) NetworkClient(worker.endpoint(), 3000).renew_result(
                worker.incarnation(), held_key(trace->selected), 60000);
        }
        client.release_query(id);
        if (remote) expect_released_lease(worker, trace->selected);
        EXPECT_TRUE(published_file(directory, id).empty());
        expect_service_history(history, id, trace->selected.query_id, status.state);
        if (scenario == PublicationCase::ThrowOnSuccess) {
            const auto next = client.submit_plan(4, "followup", query, false);
            ASSERT_NE(next, id);
            const auto followup = wait_terminal(client, next);
            ASSERT_EQ(followup.state, "succeeded") << followup.message;
            const auto next_artifact = client.query_artifact(next);
            EXPECT_NE(next_artifact.key(), artifact.key());
            ASSERT_NO_FATAL_FAILURE(expect_published_cursor(client, next, next_artifact));
            client.release_query(next);
        }
    }

    struct SingleResultListener final : scheduler::JobListener {
        std::shared_ptr<PublicationTrace> trace = std::make_shared<PublicationTrace>();
        std::exception_ptr injected;
        std::vector<std::exception_ptr> errors;
        std::vector<NativeResultPartitionReceipt> receipts;
        std::vector<std::string> events;
        bool pause = true;

        void task_succeeded(int32_t index, const std::any &value) override {
            events.push_back("output-" + std::to_string(index));
            receipts.push_back(std::any_cast<const NativeResultPartitionReceipt &>(value));
            if (pause) trace->pause();
            if (injected) std::rethrow_exception(injected);
        }
        void job_failed(std::exception_ptr error) override {
            events.emplace_back("listener-error");
            errors.push_back(error);
        }
    };

    struct DeferredDrain {
        MetadataReadManager &manager;
        std::future<std::function<void()>> drained;

        DeferredDrain(MetadataReadManager &manager, ClusterQueryService &service) : manager(manager) {
            auto proof = std::make_shared<std::promise<std::function<void()>>>();
            drained = proof->get_future();
            // Let Registry obtain the real Worker acknowledgement. Delay only
            // forwarding it to the read manager, without blocking Registry.
            manager.activate([&service, proof](const auto &worker, const auto &query, auto closed) {
                service.watch_query_drain(worker, query, [proof, closed] { proof->set_value(closed); });
            }, service.endpoint().str());
        }
        ~DeferredDrain() { manager.stop(); }
    };

    // Fail after the real ResultAction returned and the service verified the
    // descriptor, but before it registered the result or attempted archival.
    class FailBeforeRegistration final : public ExecutionLifecycle {
    public:
        explicit FailBeforeRegistration(std::shared_ptr<ExecutionLifecycle> original)
            : original_(std::move(original)) {}
        void bind(const std::string &query) override { original_->bind(query); }
        void before_dispatch(const SchedulingWorker &worker) override { original_->before_dispatch(worker); }
        void execution_started() override { original_->execution_started(); }
        void local_drained() override { original_->local_drained(); }
        void finish(bool success) override {
            if (success) throw std::runtime_error("injected failure before result registration");
            original_->finish(false);
        }
    private:
        std::shared_ptr<ExecutionLifecycle> original_;
    };
    enum class ActionOutcome { Success, CallbackFailure, RegistrationFailure };

    void compare_action_completion(ActionOutcome outcome, QueryResultDelivery delivery = QueryResultDelivery::LocalFile) {
        using namespace std::chrono_literals;
        const bool remote = delivery == QueryResultDelivery::RemotePartitions;
        const bool fail = outcome != ActionOutcome::Success;
        const bool callback_failure = outcome == ActionOutcome::CallbackFailure;
        TableDefinition table({input("pinned", "(NULL,2),(1,3),(1,3),(4,0)")}, fields);
        table.snapshot = SourceSnapshot{"fixed-table", 7, "file:///fixed.metadata.json", 11};
        const auto query = projection(table);
        const auto journal = root / "journal";
        FixedReadPeer peer(journal, table);
        auto manager = std::make_shared<MetadataReadManager>(peer.endpoint);
        FixedQuerySources sources(FixedSourceResolver({}, {{"t", "local.default.t"}}, peer.endpoint, {}, true,
            [](const std::string &) { return std::optional<std::string>{}; }),
            [](const std::string &principal) {
                if (principal != "reader") throw ClusterQueryError("42501", "unexpected reader");
            }, false, false);
        execution::PlanningHeapHost host;
        auto listener = std::make_shared<SingleResultListener>();
        auto next_listener = std::make_shared<SingleResultListener>();
        next_listener->pause = false;
        const std::string detail = callback_failure ? "injected final partition callback failure" :
            "injected failure before result registration";
        if (callback_failure) listener->injected = std::make_exception_ptr(std::runtime_error(detail));
        auto reached = listener->trace->reached.get_future();
        auto retired = listener->trace->retired.get_future();
        auto next_retired = next_listener->trace->retired.get_future();
        const auto resolve = [&](const NativeQuery &plan, uint32_t partitions, const std::string &principal,
                const PlanningCheck &check) -> CompiledQuery {
            check();
            const bool followup = principal == "followup";
            auto target = followup ? next_listener : listener;
            auto scope = followup ? nullptr : manager->create();
            try {
                const auto fixed = followup ? TableCatalog{{"t", table}} :
                    sources(plan, principal, SourceAccess::Read, check, scope);
                auto compiled = test::observed_native_read(host.dispatcher(), plan, fixed, [target](auto &job) {
                    if (job.make_listener || job.action_failed)
                        throw std::logic_error("unexpected native Job callbacks");
                    job.make_listener = [target] { return target; };
                    job.action_failed = [target](std::exception_ptr error) {
                        target->events.emplace_back("action-error");
                        target->errors.push_back(error);
                    };
                });
                validate_plan(compiled);
                if (partitions != 4 || compiled.stages.size() != 1 || compiled.stages.front().tasks.size() != 1 ||
                    !compiled.stages.front().exchanges.empty() || !compiled.result_action_factory ||
                    compiled.read_published || compiled.lifecycle || result_schema(compiled) != expected)
                    throw std::logic_error("unexpected observed read");
                compiled.lifecycle = scope;
                if (!followup && outcome == ActionOutcome::RegistrationFailure)
                    compiled.lifecycle = std::make_shared<FailBeforeRegistration>(scope);
                compiled.read_published = [owner = std::make_shared<ServiceNotification>(target->trace)] {
                    ++owner->trace->notifications;
                };
                return compiled;
            } catch (...) {
                if (scope) scope->finish(false);
                throw;
            }
        };

        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker");
        worker.start();
        NetworkOptions options;
        options.aqe_enabled = false;
        const auto directory = root / "service";
        ClusterQueryService service({"127.0.0.1", 0}, "127.0.0.1", directory, options, 60000, resolve);
        DeferredDrain drain(*manager, service);
        WorkerRegistration membership(service.endpoint(), worker, 50);
        ASSERT_NO_FATAL_FAILURE(wait_registered(worker));
        ClusterClient client(service.endpoint(), 3000);
        const auto id = client.submit_plan(4, "reader", query, remote);
        fs::path file;
        {
            Resume resume{*listener->trace};
            ASSERT_EQ(reached.wait_for(10s), std::future_status::ready) << client.query_artifact(id).detail();
            file = published_file(directory, id);
            ASSERT_EQ(file.empty(), remote);
            ASSERT_EQ(listener->receipts.size(), 1u);
            const auto &receipt = listener->receipts.front();
            EXPECT_EQ(receipt.output_id, 0u);
            ASSERT_EQ(receipt.remote, remote);
            if (remote) {
                ASSERT_TRUE(receipt.selected);
                ASSERT_NO_FATAL_FAILURE(expect_remote_files(worker, {receipt.selected}, {receipt.selected->identity},
                    receipt.publication.bytes, receipt.publication.sha256));
            } else {
                const auto digest = fingerprint_local_file(file);
                EXPECT_EQ(receipt.publication.bytes, digest.bytes);
                EXPECT_EQ(receipt.publication.sha256, digest.sha256);
            }
            const auto pending = client.query_artifact(id);
            EXPECT_EQ(pending.state(), "running");
            EXPECT_TRUE(pending.key().empty());
            ASSERT_NO_FATAL_FAILURE(expect_no_cursor(client, id));
            peer.expect_held();
        }
        const auto status = wait_terminal(client, id);
        ASSERT_EQ(status.state, fail ? "failed" : "succeeded") << status.message;
        EXPECT_EQ(status.phase, fail ? "execution" : "result");
        EXPECT_EQ(status.sqlstate, fail ? "XX000" : "");
        if (fail) EXPECT_NE(status.message.find(detail), std::string::npos) << status.message;
        ASSERT_EQ(retired.wait_for(5s), std::future_status::ready);
        EXPECT_FALSE(listener->trace->timed_out);
        EXPECT_EQ(listener->trace->notifications, fail ? 0u : 1u);
        std::vector<std::string> events{"output-0"};
        if (callback_failure) events.insert(events.end(), {"action-error", "listener-error"});
        EXPECT_EQ(listener->events, events);
        ASSERT_EQ(listener->errors.size(), callback_failure ? 2u : 0u);
        for (const auto &error : listener->errors) EXPECT_EQ(error, listener->injected);
        ASSERT_EQ(listener->receipts.size(), 1u);
        const auto &receipt = listener->receipts.front();
        ASSERT_TRUE(receipt.selected && receipt.definition);
        const auto &selected = receipt.selected->identity;
        ASSERT_FALSE(selected.query_id.empty());
        EXPECT_EQ(selected.query_id, receipt.definition->query());
        EXPECT_EQ(selected.attempt_id, 0u);
        EXPECT_EQ(receipt.stage_round, 1u);
        const auto history = directory / "logs" / "query-history.log";
        expect_execution_history(history, {selected}, 1, 1, receipt.definition->sha256(), receipt.publication.sha256,
            callback_failure);
        const auto artifact = client.query_artifact(id);
        EXPECT_EQ(artifact.state(), status.state);
        EXPECT_FALSE(artifact.sealed_empty());
        if (fail) {
            EXPECT_TRUE(artifact.key().empty());
            EXPECT_TRUE(artifact.sha256().empty());
            EXPECT_EQ(artifact.bytes(), 0u);
            ASSERT_NO_FATAL_FAILURE(expect_no_cursor(client, id));
        } else {
            EXPECT_EQ(artifact.bytes(), receipt.publication.bytes);
            EXPECT_EQ(artifact.sha256(), receipt.publication.sha256);
            ASSERT_NO_FATAL_FAILURE(expect_published_cursor(client, id, artifact));
        }
        ASSERT_EQ(drain.drained.wait_for(5s), std::future_status::ready);
        ASSERT_TRUE(peer.recorded.load());
        peer.expect_held();
        EXPECT_FALSE(fs::is_empty(journal));
        if (remote) {
            EXPECT_TRUE(published_file(directory, id).empty());
            // The paused callback already proved this exact lease existed.
            // Failure cleanup must precede client release and input drain.
            if (fail) {
                ASSERT_NO_FATAL_FAILURE(expect_released_lease(worker, selected));
            } else {
                NetworkClient(worker.endpoint(), 3000).renew_result(worker.incarnation(), held_key(selected), 60000);
            }
        } else {
            EXPECT_TRUE(fs::is_regular_file(file));
        }
        client.release_query(id);
        if (!remote) EXPECT_FALSE(fs::exists(file.parent_path()));
        if (remote) ASSERT_NO_FATAL_FAILURE(expect_released_lease(worker, selected));
        expect_service_history(history, id, selected.query_id, status.state);
        peer.expect_held();
        EXPECT_FALSE(manager->query_drained(selected.query_id));
        drain.drained.get()();
        ASSERT_NO_FATAL_FAILURE(peer.expect_released(selected.query_id, &worker, !fail));
        EXPECT_TRUE(fs::is_empty(journal));

        const auto next = client.submit_plan(4, "followup", query, remote);
        ASSERT_NE(next, id);
        const auto followup = wait_terminal(client, next);
        ASSERT_EQ(followup.state, "succeeded") << followup.message;
        ASSERT_EQ(next_retired.wait_for(5s), std::future_status::ready);
        ASSERT_EQ(next_listener->receipts.size(), 1u);
        ASSERT_TRUE(next_listener->receipts.front().selected);
        const auto &next_receipt = next_listener->receipts.front();
        EXPECT_NE(next_receipt.selected->identity.query_id, selected.query_id);
        EXPECT_EQ(next_receipt.remote, remote);
        EXPECT_EQ(next_listener->trace->notifications, 1u);
        ASSERT_NO_FATAL_FAILURE(expect_published_cursor(client, next, client.query_artifact(next)));
        client.release_query(next);
        if (remote) expect_released_lease(worker, next_receipt.selected->identity);
    }

    static CompiledQuery unexpected_read(const NativeQuery &, uint32_t, const std::string &, const PlanningCheck &) {
        throw std::logic_error("service bypassed the Job resolver");
    }

    struct ReadTrace {
        std::atomic<size_t> authorizations{0}, observations{0};
    };

    static FixedQuerySources scoped_sources(FixedReadPeer &peer, ReadTrace &reads, bool pruning = false) {
        return FixedQuerySources(FixedSourceResolver({}, peer.catalog(), peer.endpoint, {}, true,
            [](const std::string &) { return std::optional<std::string>{}; }),
            [&reads](const std::string &principal) {
                ++reads.authorizations;
                if (principal != "reader") throw ClusterQueryError("42501", "unexpected reader");
            }, pruning, pruning);
    }

    ScopedQueryCompiler scoped_compiler(const std::shared_ptr<MetadataReadManager> &manager,
            const FixedQuerySources &sources, ReadTrace &reads, const std::shared_ptr<PublicationTrace> &trace,
            bool disable_pruning = false, JoinStrategy strategy = JoinStrategy::Auto,
            std::map<std::string, std::string> catalog = {{"t", "local.default.t"}},
            bool coalesce_fragment = false,
            ScopedQueryCompilerOptions::SourceOptions source = {false, true, 128ULL << 20, 4ULL << 20},
            bool reuse_hash_partitioning = false) const {
        ScopedQueryCompilerOptions options{};
        options.reuse_hash_partitioning = reuse_hash_partitioning;
        options.coalesce_fragment_result = coalesce_fragment;
        options.adaptive_coalesce = coalesce_fragment;
        options.strategy = strategy;
        options.source = source;
        if (disable_pruning) options.native_optimizer.rules[NativeOptimizerRule::UnusedColumns] = false;
        if (trace) options.observe = [&reads, trace](const ReadStatisticsInput &, const TableCatalog &, const std::string &) {
            if (++reads.observations != 1) throw std::logic_error("duplicate read observation");
            return [owner = std::make_shared<ServiceNotification>(trace)] { ++owner->trace->notifications; };
        };
        return ScopedQueryCompiler(manager, std::move(catalog),
            [](const std::string &) { return std::optional<std::string>{}; }, runtime, application, sources, options);
    }

    void observe_scoped_job(CompiledQuery &job, const std::shared_ptr<PublicationTrace> &trace,
            PublicationCase scenario, bool fragment) const {
        if (!job.lifecycle || !job.native_job || bool(job.native_job->fragment) != fragment ||
            !job.result_action_factory || !job.read_published ||
            (fragment && (job.adaptive || result_schema(job) != expected)))
            throw std::logic_error("unexpected scoped read Job");
        trace->result_port = job.result_port;
        observe_materialization(job, trace, scenario);
    }

    // Keep the real action, its immutable Job identity and its observer intact.
    // Pause after the real action accepts publication, before the service
    // receives the value. The failure case never hands the value back.
    class FragmentDeliveryProbe final : public ResultActionFactory {
        struct Action final : ResultAction {
            std::unique_ptr<ResultAction> original;
            std::shared_ptr<PublicationTrace> trace;
            bool fail = false;
            DeliveredQueryResult execute(NetworkCoordinator &coordinator, QueryExecutionDefinition definition,
                    QueryResultDelivery delivery) override {
                auto result = original->execute(coordinator, std::move(definition), delivery);
                if (delivery == QueryResultDelivery::LocalFile && !fs::is_regular_file(result.artifact))
                    throw std::logic_error("missing local fragment delivery");
                trace->delivered = result;
                trace->pause();
                if (fail) throw std::runtime_error("injected failure after fragment delivery");
                return result;
            }
        };
    public:
        FragmentDeliveryProbe(std::shared_ptr<const ResultActionFactory> original,
                std::shared_ptr<PublicationTrace> trace, bool fail)
            : original_(std::move(original)), trace_(std::move(trace)), fail_(fail) {}
        std::unique_ptr<ResultAction> create() const override {
            auto action = std::make_unique<Action>();
            action->original = original_->create();
            if (!action->original) throw std::logic_error("missing fragment action");
            action->trace = trace_;
            action->fail = fail_;
            return action;
        }
    private:
        std::shared_ptr<const ResultActionFactory> original_;
        std::shared_ptr<PublicationTrace> trace_;
        bool fail_;
    };

    static void release_fragment_request(ClusterClient &client, const std::string &id) {
        using namespace std::chrono_literals;
        const auto deadline = std::chrono::steady_clock::now() + 3s;
        for (;;) {
            try {
                client.release_query(id);
                return;
            } catch (const WorkerBusy &busy) {
                // Only retry rejection before admission. Never mask cleanup failures.
                if (std::string(busy.what()) != "query release registry busy; retry the same query" ||
                    std::chrono::steady_clock::now() >= deadline) throw;
                std::this_thread::sleep_for(10ms);
            }
        }
    }

    enum class ReadGraph { Group, HashLeft, HashRight, Broadcast, HashRegion, BroadcastRegion, SharedJoin, SharedGroups };
    enum class ExchangeCase { Local, RepairMap, RemoteEmpty, CancelMap, FailDelivery };

    enum class ResultRead { Fixed, Merge, Sparse, DisableAQE, DisableCoalesce };

    struct ExchangeTrace : PublicationTrace {
        std::string expected_revision;
        std::map<uint32_t, std::shared_ptr<const Materialization>> other_stages;
    };

    class ExchangeObserver final : public AdaptiveMaterializationObserver {
    public:
        ExchangeObserver(std::shared_ptr<ExchangeTrace> trace, ExchangeCase scenario, ReadGraph graph,
                const ExecutionPlan &plan)
            : trace_(std::move(trace)), scenario_(scenario), result_(plan.result_stage),
              results_(!trace_->expected_revision.empty() ? trace_->expected_tasks : graph == ReadGraph::Broadcast ? 2 : 4) {
            const bool regroup = graph == ReadGraph::HashRegion || graph == ReadGraph::BroadcastRegion;
            const bool shared = graph == ReadGraph::SharedJoin || graph == ReadGraph::SharedGroups;
            const auto name = shared ? "events" : graph == ReadGraph::Group ? "t" :
                graph == ReadGraph::HashLeft ? "orders" : "customers";
            const PlanStage *target = nullptr;
            for (const auto &stage : plan.stages) {
                if (stage.id == result_) continue;
                const auto &sources = stage.native_fragment->sources;
                if (regroup ? sources.size() == 2 : sources.at(0).identity == name) target = &stage;
                else other_stages_.emplace(stage.id, stage.tasks.size());
            }
            if (!target) throw std::logic_error("missing target writer");
            const auto &writer = *target;
            map_ = writer.id;
            port_ = writer.exchanges.at(0).port;
            maps_ = graph == ReadGraph::HashRegion ? 4 : 2;
            if (writer.tasks.size() != maps_) throw std::logic_error("unexpected writer task domain");
            if (!regroup && trace_->expected_tasks != 2) target_ = writer.tasks.back().id;
            trace_->recovery = std::make_shared<RecoveryTrace>();
        }
        void completed(uint32_t stage, std::shared_ptr<const Materialization> current) override {
            if (!current || current->statistics.stage_id != stage) throw std::logic_error("wrong Exchange stage");
            const auto &selected = current->statistics.selected;
            if (stage == result_) {
                if (selected.size() != results_ || trace_->selection) throw std::logic_error("unexpected final selection");
                trace_->selection = std::move(current);
                return;
            }
            const auto found = other_stages_.find(stage);
            if (found != other_stages_.end()) {
                if (selected.size() != found->second || !trace_->other_stages.emplace(stage, std::move(current)).second)
                    throw std::logic_error("unexpected non-target stage completion");
                return;
            }
            if (stage != map_ || selected.size() != maps_) throw std::logic_error("unexpected map selection");
            if (scenario_ == ExchangeCase::RepairMap) {
                if (!loss_) {
                    // Hash Join buckets can be empty. Lose an actual
                    // intermediate block before any group reader fetches it.
                    if (!target_) {
                        for (const auto &block : current->blocks) {
                            if (block.output.port != port_ || !block.output.rows) continue;
                            // Target the second interval by bucket, independent of map order.
                            if (trace_->expected_tasks == 2 && block.output.partition != 2) continue;
                            target_ = block.producer.task_id;
                            break;
                        }
                    }
                    if (!target_) throw std::logic_error("no nonempty target block");
                    const TaskIdentity target{current->statistics.query_id, map_, *target_, 0};
                    loss_ = std::make_unique<LoseSelectedFile>(trace_->tasks, target, port_, trace_->recovery, maps_);
                }
                loss_->completed(stage, std::move(current));
            } else {
                trace_->recovery->completed.push_back(std::move(current));
                if (scenario_ == ExchangeCase::CancelMap) trace_->pause();
            }
        }
        void invalidated(const TaskIdentity &id, const std::string &) override {
            trace_->recovery->invalidated.push_back(id);
        }
        std::optional<AdaptiveShuffleStatistics> shuffle_statistics(
                std::shared_ptr<const Materialization>, uint32_t) override { return {}; }
        void close(std::exception_ptr error) override {
            ++trace_->closes;
            trace_->error = error;
        }
    private:
        std::shared_ptr<ExchangeTrace> trace_;
        ExchangeCase scenario_;
        uint32_t result_, map_, port_;
        size_t results_, maps_;
        std::optional<uint32_t> target_;
        std::map<uint32_t, size_t> other_stages_;
        std::unique_ptr<LoseSelectedFile> loss_;
    };

    TableDefinition sparse_group_inputs(std::vector<ResultRow> &expected_rows) {
        // Give each middle bucket one large, poorly compressible block.
        // Empty edge buckets join their neighbors at the minimum size.
        const auto write = [&](unsigned bucket) {
            const auto path = root / ("bucket-" + std::to_string(bucket) + ".parquet");
            std::string key;
            oracle->query("SELECT i FROM range(1,512) t(i) WHERE hash(i)%4=" + std::to_string(bucket) +
                " ORDER BY i LIMIT 1", [&](duckdb_data_chunk chunk) {
                    if (duckdb_data_chunk_get_size(chunk))
                        key = std::to_string(*static_cast<const int64_t *>(
                            duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0))));
                    return true;
                });
            if (key.empty()) throw std::logic_error("missing bucket representative");
            // Consecutive pairs sum to zero, independent of their payload.
            write_input(path, "SELECT " + key + "::BIGINT k, "
                "(hash(i//2)%1000000000)::BIGINT * IF(i%2=0,1,-1) AS v FROM range(16384) t(i)");
            expected_rows.push_back({key, "16384", "0"});
            return path;
        };
        auto table = pinned_file(write(1));
        table.files.push_back(write(2));
        return table;
    }

    void exchange_service_read(ExchangeCase scenario, ReadGraph graph = ReadGraph::Group,
            ResultRead read = ResultRead::Fixed) {
        using namespace std::chrono_literals;
        const bool opt_in = read != ResultRead::Fixed;
        const bool sparse = read == ResultRead::Sparse;
        const bool merge = read == ResultRead::Merge || sparse;
        std::vector<ResultRow> sparse_rows;
        const bool branches = graph == ReadGraph::SharedGroups;
        const bool shared = branches || graph == ReadGraph::SharedJoin;
        const bool join = !shared && graph != ReadGraph::Group;
        const bool regroup = graph == ReadGraph::HashRegion || graph == ReadGraph::BroadcastRegion;
        const bool broadcast = graph == ReadGraph::Broadcast || graph == ReadGraph::BroadcastRegion;
        const size_t writers = (join && !broadcast ? 2 : 1) + (regroup ? 1 : 0);
        const size_t upstream = writers + (branches ? 2 : 0);
        const auto shape = branches ? CursorShape::SharedGroups : shared ? CursorShape::SharedJoin :
            regroup ? CursorShape::RegionTotals : join ? CursorShape::Join : CursorShape::Group;
        const bool remote = scenario != ExchangeCase::Local && scenario != ExchangeCase::CancelMap;
        const bool retry = scenario == ExchangeCase::RepairMap;
        const bool cancel = scenario == ExchangeCase::CancelMap;
        const bool fail = scenario == ExchangeCase::FailDelivery;
        const bool empty = scenario == ExchangeCase::RemoteEmpty;
        const bool success = !cancel && !fail;
        const auto file = [&](const std::string &name, const std::string &values) {
            if (!empty) return input(name, values);
            auto path = root / (name + ".parquet");
            write_input(path, "SELECT NULL::BIGINT k, NULL::BIGINT v WHERE FALSE");
            return path;
        };
        const auto tables = [&]() -> TableCatalog {
            if (sparse) return {{"t", sparse_group_inputs(sparse_rows)}};
            if (shared) {
                auto events = pinned_file(file("first", "(1,5),(2,4)"));
                events.files.push_back(file("second", "(1,7),(NULL,5)"));
                return {{"events", events}};
            }
            if (join) {
                auto inputs = pin_join(join_inputs());
                if (regroup) inputs.at("customers").files.push_back(input("c3", "(2,10)"));
                if (empty) {
                    auto &build = inputs.at("customers");
                    build.files = {file("empty1", ""), file("empty2", "")};
                }
                return inputs;
            }
            auto table = pinned_file(file("first", "(1,2),(2,NULL),(NULL,5)"));
            table.files.push_back(file("second", "(1,2),(1,NULL),(NULL,7)"));
            return {{"t", table}};
        }();
        auto query = branches ? test::grouped_union_query(tables.at("events")) :
            shared ? test::shared_join_query_fixture(tables.at("events")) :
            regroup ? joined_group(tables, GroupBy::Region) : join ? joined(tables) : grouped(tables.at("t"));
        if (regroup) std::reverse(query.relational->relations.begin(), query.relational->relations.end());
        auto trace = std::make_shared<ExchangeTrace>();
        trace->expected_tasks = sparse ? 2 : 1;
        auto reached = trace->reached.get_future();
        auto retired = trace->retired.get_future();
        FixedReadPeer peer(root / "journal", tables);
        auto manager = std::make_shared<MetadataReadManager>(peer.endpoint);
        ReadTrace reads;
        const auto strategy = broadcast ? JoinStrategy::BroadcastRight : join ? JoinStrategy::Shuffle : JoinStrategy::Auto;
        const auto compiler = scoped_compiler(manager, scoped_sources(peer, reads), reads, trace, false, strategy,
            peer.catalog(), opt_in);
        const auto resolve = [&](const NativeQuery &plan, uint32_t partitions, const std::string &principal,
                const PlanningCheck &check, PlanningJobExecutor &jobs) {
            auto job = compiler.compile_isolated_read(plan, partitions, principal, check, jobs, false);
            if (!job.lifecycle || !job.read_published || job.adaptive || !job.result_action_factory ||
                !job.native_job || !job.native_job->fragment || job.native_job->fragment->writers.size() != writers ||
                job.native_job->stages.size() != writers + 1 || job.stages.size() != upstream + 1 ||
                result_schema(job) != scalar_storage_schema(plan.native_blocks.back().output_schema))
                throw std::logic_error("missing scoped Exchange Job");
            auto policy = std::make_shared<AdaptivePhysicalPlan>();
            if (job.native_job->fragment->coalesce_result.has_value() != opt_in)
                throw std::logic_error("unexpected fragment read permission");
            policy->materialization_observer = [trace, scenario, graph, merge](auto snapshot, auto) {
                trace->definition = snapshot->sha256();
                if (merge) {
                    // Build the expected digest from the original anchors,
                    // independent of the production sizing and merge rules.
                    auto expected = snapshot->plan();
                    auto &result = expected.stages.back();
                    if (result.tasks.size() != 4) throw std::logic_error("missing initial buckets");
                    auto &group = result.shuffle_reads.at(0);
                    group.revision = 1;
                    group.tasks.clear();
                    group.boundaries = {0};
                    const uint32_t width = trace->expected_tasks == 2 ? 2 : 4;
                    auto originals = std::move(result.tasks);
                    result.tasks.clear();
                    for (uint32_t first = 0; first < 4; first += width) {
                        auto &anchor = originals.at(first);
                        if (anchor.id != first || anchor.inputs.size() != (graph == ReadGraph::Group ? 1u : 2u))
                            throw std::logic_error("missing coalesced reader");
                        for (auto &input : anchor.inputs) input.shuffle.value().bucket_end = first + width;
                        group.tasks.push_back(first);
                        group.boundaries.push_back(first + width);
                        result.tasks.push_back(std::move(anchor));
                    }
                    trace->expected_revision = make_plan_snapshot(std::move(expected), snapshot->query())->sha256();
                }
                return std::make_unique<ExchangeObserver>(trace, scenario, graph, snapshot->plan());
            };
            job.adaptive = std::move(policy);
            if (!cancel) job.result_action_factory = std::make_shared<FragmentDeliveryProbe>(
                job.result_action_factory, trace, fail);
            return job;
        };
        std::optional<test::FileBackedShuffleFixture> file_outputs;
        if (retry) {
            if (join || shared) file_outputs.emplace(false);
            else file_outputs.emplace();
        }
        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker");
        file_outputs.reset();
        worker.start();
        trace->tasks = root / "worker" / "tmp" / ("session-" + worker.incarnation()) / "tasks";
        NetworkOptions options;
        // The existing fixed graph must remain frozen even with AQE enabled.
        options.aqe_enabled = opt_in ? read != ResultRead::DisableAQE : scenario == ExchangeCase::Local || retry;
        options.aqe_rules.coalesce = read != ResultRead::DisableCoalesce;
        options.aqe_rules.coalesce_min_bytes = sparse ? 8192 : 1024 * 1024;
        if (sparse) options.aqe_rules.target_bytes = options.aqe_rules.coalesce_min_bytes;
        const auto directory = root / "service";
        ClusterQueryService service({"127.0.0.1", 0}, "127.0.0.1", directory, options, 60000,
            unexpected_read, {}, {}, {}, {}, {}, {}, {}, resolve);
        DeferredDrain drain(*manager, service);
        WorkerRegistration membership(service.endpoint(), worker, 50);
        ASSERT_NO_FATAL_FAILURE(wait_registered(worker));
        ClusterClient client(service.endpoint(), 3000);
        const auto id = client.submit_plan(4, "reader", query, remote);
        std::vector<TaskIdentity> outputs;
        {
            Resume resume{*trace};
            ASSERT_EQ(reached.wait_for(10s), std::future_status::ready) << client.query_artifact(id).detail();
            ASSERT_NO_FATAL_FAILURE(expect_no_cursor(client, id));
            peer.expect_held();
            if (cancel) {
                EXPECT_FALSE(trace->selection || trace->delivered);
                ASSERT_TRUE(client.cancel_query(id));
            } else {
                ASSERT_TRUE(trace->selection && trace->delivered);
                const auto &result = *trace->delivered;
                outputs = trace->selection->statistics.selected;
                std::sort(outputs.begin(), outputs.end(), [](const auto &a, const auto &b) { return a.task_id < b.task_id; });
                ASSERT_EQ(outputs.size(), merge ? trace->expected_tasks : graph == ReadGraph::Broadcast ? 2u : 4u);
                if (merge) {
                    EXPECT_NE(trace->expected_revision, trace->definition);
                    EXPECT_EQ(outputs.front().task_id, 0u);
                    if (sparse) {
                        EXPECT_EQ(outputs.back().task_id, 2u);
                        EXPECT_EQ(outputs.back().attempt_id, retry ? 1u : 0u);
                    } else EXPECT_EQ(outputs.front().attempt_id, retry ? 1u : 0u);
                }
                if (remote) {
                    MaterializedBlocks::Producers producers;
                    std::vector<TaskIdentity> published;
                    for (const auto &producer : trace->selection->blocks.producers) {
                        if (producer->outputs.at(0).rows || (empty && producer->identity == outputs.front())) {
                            producers.push_back(producer);
                            published.push_back(producer->identity);
                        }
                    }
                    std::sort(published.begin(), published.end(), [](const auto &a, const auto &b) { return a.task_id < b.task_id; });
                    if (!merge && (graph != ReadGraph::Broadcast || empty)) EXPECT_LT(published.size(), outputs.size());
                    if (empty) EXPECT_EQ(published.size(), 1u);
                    if (sparse) EXPECT_EQ(published, outputs);
                    ASSERT_NO_FATAL_FAILURE(expect_remote_files(worker, producers, published,
                        result.bytes, result.sha256, &result.remote_files));
                    if (sparse) {
                        for (size_t i = 0; i < sparse_rows.size(); ++i) {
                            const auto file = root / ("retained-" + std::to_string(i) + ".parquet");
                            const auto scan = "SELECT * FROM read_parquet(" + sql_string(file.string()) +
                                ") AS part(k,n,total)";
                            EXPECT_EQ(oracle->query(scan).rows, 1u);
                            EXPECT_EQ(oracle->query(scan + " WHERE k=" + sparse_rows[i][0].value() +
                                " AND n=16384 AND total=0").rows, 1u);
                        }
                    }
                }
                if (!fail) EXPECT_FALSE(client.cancel_query(id));
            }
        }
        const auto status = wait_terminal(client, id);
        ASSERT_EQ(status.state, cancel ? "cancelled" : fail ? "failed" : "succeeded") << status.message;
        if (fail) EXPECT_NE(status.message.find("injected failure after fragment delivery"), std::string::npos);
        ASSERT_EQ(retired.wait_for(5s), std::future_status::ready);
        EXPECT_EQ(trace->notifications, success ? 1u : 0u);
        EXPECT_FALSE(trace->timed_out);
        EXPECT_EQ(trace->closes, 1u);
        EXPECT_EQ(bool(trace->error), cancel);
        const auto &maps = *trace->recovery;
        ASSERT_EQ(maps.completed.size(), retry ? 2u : 1u);
        const auto &first = maps.completed.front()->statistics;
        for (const auto &map : maps.completed) EXPECT_EQ(map->statistics.plan_sha256, trace->definition);
        if (sparse) {
            ASSERT_EQ(first.port_partitions.size(), 4u);
            for (const auto &[port_bucket, stats] : first.port_partitions) {
                const bool middle = port_bucket.second == 1 || port_bucket.second == 2;
                EXPECT_EQ(stats.rows, middle ? 16384u : 0u);
                if (middle) EXPECT_GT(stats.stored_bytes, options.aqe_rules.target_bytes);
                else EXPECT_LT(stats.stored_bytes, options.aqe_rules.coalesce_min_bytes);
            }
        }
        if (branches && retry) {
            // output_lost reports the failed map first, then any outputs
            // already selected in either branch before the shared loss.
            ASSERT_FALSE(maps.invalidated.empty());
            for (size_t i = 1; i < maps.invalidated.size(); ++i) {
                const auto &retired = maps.invalidated[i];
                const auto stage = trace->other_stages.find(retired.stage_id);
                ASSERT_NE(stage, trace->other_stages.end());
                const auto &winners = stage->second->statistics.selected;
                const auto replacement = std::find_if(winners.begin(), winners.end(), [&](const auto &id) {
                    return id.query_id == retired.query_id && id.task_id == retired.task_id;
                });
                ASSERT_NE(replacement, winners.end());
                EXPECT_GT(replacement->attempt_id, retired.attempt_id);
            }
        } else {
            ASSERT_EQ(maps.invalidated.size(), retry ? 1u : 0u);
        }
        if (!cancel || regroup) {
            ASSERT_EQ(trace->other_stages.size(), upstream - 1);
            for (const auto &[stage, original] : trace->other_stages) {
                EXPECT_NE(stage, first.stage_id);
                // A branch reading the lost block may have retried. Both
                // branches must complete once before the final narrow read.
                if (!branches || !retry)
                    for (const auto &id : original->statistics.selected) EXPECT_EQ(id.attempt_id, 0u);
            }
        }
        if (retry) {
            const auto &lost = maps.invalidated.front();
            EXPECT_EQ(lost.stage_id, first.stage_id);
            EXPECT_EQ(lost.attempt_id, 0u);
            auto repaired = first.selected;
            const auto found = std::find(repaired.begin(), repaired.end(), lost);
            ASSERT_NE(found, repaired.end());
            ++found->attempt_id;
            const auto &last = maps.completed.back()->statistics.selected;
            EXPECT_TRUE(std::is_permutation(last.begin(), last.end(), repaired.begin(), repaired.end()));
            EXPECT_GT(maps.completed.back()->generation, maps.completed.front()->generation);
        }
        const auto artifact = client.query_artifact(id);
        if (!cancel) {
            EXPECT_NE(outputs.front().stage_id, first.stage_id);
            const bool early_repair = branches && retry;
            expect_execution_history(directory / "logs" / "query-history.log", outputs, retry && !early_repair ? 2 : 1,
                maps.completed.size() + upstream, merge ? trace->expected_revision : trace->definition,
                trace->delivered->sha256, {},
                upstream + (early_repair ? 1 : 0),
                broadcast ? (regroup ? 1 : maps.completed.size()) : 0, regroup ? 3 : 2);
        } else {
            EXPECT_FALSE(trace->selection || trace->delivered);
            drain_logging();
            std::ifstream history(directory / "logs" / "query-history.log");
            ASSERT_TRUE(history.is_open());
            size_t closes = 0, collections = 0;
            for (std::string line; std::getline(history, line);) {
                if (line.find(R"("component":"native_job")") == std::string::npos) continue;
                if (broadcast && line.find(R"("event":"native_broadcast_)") != std::string::npos) {
                    if (line.find(R"("event":"native_broadcast_job_completed")") != std::string::npos) ++collections;
                    continue;
                }
                EXPECT_NE(line.find(R"("event":"native_job_closed_failure")"), std::string::npos) << line;
                ++closes;
            }
            EXPECT_EQ(closes, 1u);
            EXPECT_EQ(collections, broadcast ? 1u : 0u);
        }
        if (success) {
            EXPECT_EQ(artifact.sha256(), trace->delivered->sha256);
            ASSERT_NO_FATAL_FAILURE(expect_published_cursor(client, id, artifact, empty, "exchange", false, shape, sparse_rows));
        } else {
            EXPECT_TRUE(artifact.key().empty());
            ASSERT_NO_FATAL_FAILURE(expect_no_cursor(client, id));
        }
        ASSERT_EQ(drain.drained.wait_for(5s), std::future_status::ready);
        release_fragment_request(client, id);
        if (remote) for (const auto &output : outputs) expect_released_lease(worker, output);
        EXPECT_EQ(reads.authorizations.load(), 1u);
        EXPECT_EQ(reads.observations.load(), 1u);
        peer.expect_held();
        EXPECT_FALSE(manager->query_drained(first.query_id));
        drain.drained.get()();
        ASSERT_NO_FATAL_FAILURE(peer.expect_released(first.query_id, &worker, success));
        EXPECT_TRUE(manager->query_drained(first.query_id));
    }

    // The scoped compiler leaves SQL counters off. Use the direct fragment
    // compiler with the real service handoff and its normal completion adapter.
    void counted_remote_projection(PublicationCase scenario) {
        using namespace std::chrono_literals;
        const bool cancel = scenario == PublicationCase::CancelSelected;
        auto table = pinned_file(input("one", "(NULL,2),(5,0)"));
        table.files.push_back(input("two", "(1,3),(1,3),(2,NULL)"));
        auto trace = std::make_shared<PublicationTrace>();
        trace->expected_tasks = 2;
        auto reached = trace->reached.get_future();
        auto retired = trace->retired.get_future();
        const auto resolve = [&](const NativeQuery &plan, uint32_t partitions, const std::string &,
                const PlanningCheck &check) {
            auto job = application->compile_fragment_job(plan, {{"t", table}}, partitions, check, true);
            const auto &stage = job.stages.at(0);
            const auto &binding = stage.native_fragment->metrics.at(0).binding;
            trace->counter = std::dynamic_pointer_cast<execution::metric::SQLMetric>(
                util::AccumulatorContext::get(binding.accumulator));
            if (stage.tasks.size() != 2 || !trace->counter || trace->counter->value() != 0 ||
                trace->counter->native_row_count_identity() != binding.definition.identity)
                throw std::logic_error("missing original projection counter");
            trace->result_port = job.result_port;
            observe_publication(job, trace, scenario);
            return job;
        };
        test::FileBackedShuffleFixture files;
        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker");
        files.restore();
        worker.start();
        trace->tasks = root / "worker" / "tmp" / ("session-" + worker.incarnation()) / "tasks";
        const auto directory = root / "service";
        ClusterQueryService service({"127.0.0.1", 0}, "127.0.0.1", directory, NetworkOptions{}, 60000, resolve);
        WorkerRegistration membership(service.endpoint(), worker, 50);
        ASSERT_NO_FATAL_FAILURE(wait_registered(worker));
        ClusterClient client(service.endpoint(), 3000);
        const auto id = client.submit_plan(4, "reader", projection(table), true);
        if (cancel) {
            Resume resume{*trace};
            ASSERT_EQ(reached.wait_for(10s), std::future_status::ready) << client.query_artifact(id).detail();
            EXPECT_EQ(trace->counts, (std::vector<int64_t>{3}));
            ASSERT_NO_FATAL_FAILURE(expect_no_cursor(client, id));
            ASSERT_TRUE(client.cancel_query(id));
        }
        const auto status = wait_terminal(client, id);
        ASSERT_EQ(status.state, cancel ? "cancelled" : "succeeded") << status.message;
        ASSERT_EQ(retired.wait_for(5s), std::future_status::ready);
        ASSERT_TRUE(trace->counter && trace->selection);
        EXPECT_FALSE(trace->timed_out);
        EXPECT_EQ(trace->counter->value(), 3);
        EXPECT_EQ(trace->counts, std::vector<int64_t>(cancel ? 1 : 2, 3));
        EXPECT_EQ(trace->notifications, cancel ? 0u : 1u);
        EXPECT_EQ(trace->closes, 1u);
        EXPECT_EQ(bool(trace->error), cancel);
        const auto &stats = trace->selection->statistics;
        const TaskIdentity lost{stats.query_id, stats.stage_id, 1, 0};
        const std::vector<TaskIdentity> outputs{{stats.query_id, stats.stage_id, 0, 0},
            {stats.query_id, stats.stage_id, 1, cancel ? 0u : 1u}};
        EXPECT_TRUE(std::is_permutation(outputs.begin(), outputs.end(), stats.selected.begin(), stats.selected.end()));
        const auto artifact = client.query_artifact(id);
        if (cancel) {
            EXPECT_TRUE(artifact.key().empty());
            ASSERT_NO_FATAL_FAILURE(expect_no_cursor(client, id));
        } else {
            ASSERT_TRUE(trace->recovery);
            EXPECT_EQ(trace->recovery->invalidated, std::vector<TaskIdentity>{lost});
            expect_released_lease(worker, lost);
            ASSERT_NO_FATAL_FAILURE(expect_remote_files(worker, trace->selection->blocks.producers,
                outputs, artifact.bytes(), artifact.sha256()));
            ASSERT_NO_FATAL_FAILURE(expect_published_cursor(client, id, artifact));
        }
        release_fragment_request(client, id);
        for (const auto &output : outputs) expect_released_lease(worker, output);
    }

    void remote_split_delivery(PublicationCase scenario) {
        using namespace std::chrono_literals;
        const bool retry = scenario == PublicationCase::RemoteRetry;
        const bool filtered = scenario == PublicationCase::RemoteFiltered;
        auto table = pinned_file(input("first", retry ? "(NULL,2)" : "(4,0)"));
        table.files.push_back(input("second", filtered ? "(2,NULL)" :
            retry ? "(1,3),(1,3)" : "(NULL,2),(1,3),(1,3)"));
        const auto query = projection(table);
        auto trace = std::make_shared<PublicationTrace>();
        auto reached = trace->reached.get_future();
        auto retired = trace->retired.get_future();
        trace->expected_tasks = 2;
        FixedReadPeer peer(root / "journal", table);
        auto manager = std::make_shared<MetadataReadManager>(peer.endpoint);
        ReadTrace reads;
        const auto compiler = scoped_compiler(manager, scoped_sources(peer, reads), reads, trace);
        const auto resolve = [&](const NativeQuery &plan, uint32_t partitions, const std::string &principal,
                const PlanningCheck &check, PlanningJobExecutor &jobs) {
            auto job = compiler.compile_isolated_read(plan, partitions, principal, check, jobs, false);
            observe_scoped_job(job, trace, scenario, true);
            job.result_action_factory = std::make_shared<FragmentDeliveryProbe>(job.result_action_factory, trace, false);
            return job;
        };
        std::optional<test::FileBackedShuffleFixture> file_outputs;
        if (retry) file_outputs.emplace();
        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker");
        file_outputs.reset();
        worker.start();
        trace->tasks = root / "worker" / "tmp" / ("session-" + worker.incarnation()) / "tasks";
        NetworkOptions options;
        options.aqe_enabled = false;
        const auto directory = root / "service";
        ClusterQueryService service({"127.0.0.1", 0}, "127.0.0.1", directory, options, 60000,
            unexpected_read, {}, {}, {}, {}, {}, {}, {}, resolve);
        DeferredDrain drain(*manager, service);
        WorkerRegistration membership(service.endpoint(), worker, 50);
        ASSERT_NO_FATAL_FAILURE(wait_registered(worker));
        ClusterClient client(service.endpoint(), 3000);
        const auto id = client.submit_plan(4, "reader", query, true);
        std::vector<TaskIdentity> outputs;
        {
            Resume resume{*trace};
            ASSERT_EQ(reached.wait_for(10s), std::future_status::ready) << client.query_artifact(id).detail();
            ASSERT_TRUE(trace->selection && trace->delivered);
            const auto &selection = *trace->selection;
            const auto &result = *trace->delivered;
            const auto &execution = selection.statistics.query_id;
            const auto stage = selection.statistics.stage_id;
            outputs = {{execution, stage, 0, 0}, {execution, stage, 1, retry ? 1u : 0u}};
            const auto &selected = selection.statistics.selected;
            ASSERT_TRUE(std::is_permutation(selected.begin(), selected.end(), outputs.begin(), outputs.end()));
            if (retry) {
                ASSERT_TRUE(trace->recovery);
                const TaskIdentity lost{execution, stage, 1, 0};
                EXPECT_EQ(trace->recovery->invalidated, std::vector<TaskIdentity>{lost});
                ASSERT_EQ(trace->recovery->completed.size(), 2u);
                const auto &first = trace->recovery->completed.front()->statistics.selected;
                const std::vector<TaskIdentity> initial{outputs.front(), lost};
                EXPECT_TRUE(std::is_permutation(first.begin(), first.end(), initial.begin(), initial.end()));
                expect_released_lease(worker, lost);
            }
            // A mixed result publishes only the second task. An all-empty
            // result retains the first typed file. Both tasks get receipts.
            const auto published = retry ? outputs : std::vector<TaskIdentity>{outputs[filtered ? 0 : 1]};
            MaterializedBlocks::Producers producers;
            for (const auto &producer : selection.blocks.producers)
                if (std::find(published.begin(), published.end(), producer->identity) != published.end())
                    producers.push_back(producer);
            ASSERT_NO_FATAL_FAILURE(expect_remote_files(worker, producers, published,
                result.bytes, result.sha256, &result.remote_files));
            if (!retry) expect_released_lease(worker, outputs[filtered ? 1 : 0]);
        }
        const auto status = wait_terminal(client, id);
        ASSERT_EQ(status.state, "succeeded") << status.message;
        ASSERT_EQ(retired.wait_for(5s), std::future_status::ready);
        EXPECT_FALSE(trace->timed_out);
        EXPECT_EQ(trace->notifications, 1u);
        EXPECT_EQ(trace->completions, retry ? 2u : 1u);
        EXPECT_EQ(trace->invalidations, retry ? 1u : 0u);
        EXPECT_EQ(trace->closes, 1u);
        const auto artifact = client.query_artifact(id);
        EXPECT_EQ(artifact.sha256(), trace->delivered->sha256);
        expect_execution_history(directory / "logs" / "query-history.log", outputs,
            retry ? 2 : 1, retry ? 2 : 1, trace->definition, artifact.sha256());
        ASSERT_NO_FATAL_FAILURE(expect_published_cursor(client, id, artifact, filtered));
        ASSERT_EQ(drain.drained.wait_for(5s), std::future_status::ready);
        release_fragment_request(client, id);
        for (const auto &output : outputs) expect_released_lease(worker, output);
        EXPECT_EQ(reads.authorizations.load(), 1u);
        EXPECT_EQ(reads.observations.load(), 1u);
        peer.expect_held();
        const auto &execution = outputs.front().query_id;
        EXPECT_FALSE(manager->query_drained(execution));
        drain.drained.get()();
        ASSERT_NO_FATAL_FAILURE(peer.expect_released(execution, &worker, true));
        EXPECT_TRUE(manager->query_drained(execution));
    }

    void fragment_service_read(PublicationCase scenario, QueryResultDelivery delivery = QueryResultDelivery::LocalFile,
            bool disable_pruning = false) {
        using namespace std::chrono_literals;
        const bool cancelled = scenario == PublicationCase::CancelSelected;
        const bool fail = scenario == PublicationCase::FailAfterDelivery;
        const bool remote = delivery == QueryResultDelivery::RemotePartitions;
        const bool filtered = scenario == PublicationCase::RemoteFiltered;
        const bool retry = scenario == PublicationCase::RemoteRetry;
        const bool success = remote ? filtered || retry || scenario == PublicationCase::RemoteRows :
            scenario == PublicationCase::CancelPublished;
        ASSERT_TRUE(cancelled || fail || success);
        const auto table = pinned_file(input("pinned", filtered ? "(1,0),(2,NULL)" : "(NULL,2),(1,3),(1,3),(4,0)"));
        const auto query = projection(table);
        const auto journal = root / "journal";
        FixedReadPeer peer(journal, table);
        auto manager = std::make_shared<MetadataReadManager>(peer.endpoint);
        ReadTrace reads;
        auto trace = std::make_shared<PublicationTrace>();
        const auto compiler = scoped_compiler(manager, scoped_sources(peer, reads), reads, trace, disable_pruning);
        auto reached = trace->reached.get_future();
        auto retired = trace->retired.get_future();
        auto next_trace = std::make_shared<PublicationTrace>();
        auto next_retired = next_trace->retired.get_future();
        const auto resolve = [&](const NativeQuery &plan, uint32_t partitions, const std::string &principal,
                const PlanningCheck &check, PlanningJobExecutor &jobs) {
            // Use the same test-owned file without a second metadata transaction.
            // Compare successful remote reads with an independent production
            // compilation. After failure exercise the fragment path again.
            if (principal == "followup") {
                check();
                auto next = success ? production(plan, {{"t", table}}).query :
                    application->compile_fragment_job(plan, {{"t", table}}, partitions, check);
                if (!next.native_job || bool(next.native_job->fragment) == success || !next.result_action_factory)
                    throw std::logic_error("unexpected followup Job");
                if (remote) observe_publication(next, next_trace, PublicationCase::RemoteRows);
                return next;
            }
            auto job = compiler.compile_isolated_read(plan, partitions, principal, check, jobs, false);
            observe_scoped_job(job, trace, scenario, !disable_pruning);
            if (fail || (remote && success))
                job.result_action_factory = std::make_shared<FragmentDeliveryProbe>(job.result_action_factory, trace, fail);
            return job;
        };
        std::optional<test::FileBackedShuffleFixture> file_outputs;
        if (retry) file_outputs.emplace();
        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker");
        file_outputs.reset();
        worker.start();
        if (retry) trace->tasks = root / "worker" / "tmp" / ("session-" + worker.incarnation()) / "tasks";
        NetworkOptions options;
        options.aqe_enabled = false;
        const auto directory = root / "service";
        ClusterQueryService service({"127.0.0.1", 0}, "127.0.0.1", directory, options, 60000,
            unexpected_read, {}, {}, {}, {}, {}, {}, {}, resolve);
        DeferredDrain drain(*manager, service);
        WorkerRegistration membership(service.endpoint(), worker, 50);
        ASSERT_NO_FATAL_FAILURE(wait_registered(worker));
        ClusterClient client(service.endpoint(), 3000);
        const auto id = client.submit_plan(4, "reader", query, remote);
        std::optional<FileFingerprint> committed;
        {
            Resume resume{*trace};
            ASSERT_EQ(reached.wait_for(10s), std::future_status::ready) << client.query_artifact(id).detail();
            const auto pending = client.query_artifact(id);
            EXPECT_EQ(pending.state(), "running");
            EXPECT_TRUE(pending.key().empty());
            ASSERT_NO_FATAL_FAILURE(expect_no_cursor(client, id));
            const auto file = published_file(directory, id);
            ASSERT_EQ(file.empty(), remote || cancelled);
            if (remote && !cancelled) {
                ASSERT_TRUE(trace->selection && trace->delivered);
                const auto &result = *trace->delivered;
                EXPECT_TRUE(result.artifact.empty());
                EXPECT_FALSE(result.sealed_empty);
                ASSERT_NO_FATAL_FAILURE(expect_remote_files(worker, trace->selection->blocks.producers,
                    {trace->selected}, result.bytes, result.sha256, &result.remote_files));
                const auto &output = trace->selection->blocks.producers.front()->outputs.front();
                EXPECT_EQ(output.port, trace->result_port);
                EXPECT_EQ(output.rows, filtered ? 0u : 3u);
                committed = FileFingerprint{result.bytes, result.sha256};
            } else if (!cancelled) {
                committed = fingerprint_local_file(file);
            }
            peer.expect_held();
            if (!fail) EXPECT_EQ(client.cancel_query(id), cancelled);
        }
        const auto status = wait_terminal(client, id);
        ASSERT_EQ(status.state, cancelled ? "cancelled" : fail ? "failed" : "succeeded") << status.message;
        EXPECT_EQ(status.phase, success ? "result" : "execution");
        EXPECT_EQ(status.sqlstate, cancelled ? "57014" : fail ? "XX000" : "");
        if (fail) EXPECT_NE(status.message.find("injected failure after fragment delivery"), std::string::npos);
        ASSERT_EQ(retired.wait_for(5s), std::future_status::ready);
        EXPECT_FALSE(trace->timed_out);
        EXPECT_EQ(trace->notifications, success ? 1u : 0u);
        EXPECT_EQ(trace->completions, retry ? 2u : 1u);
        EXPECT_EQ(trace->invalidations, retry ? 1u : 0u);
        EXPECT_EQ(trace->closes, 1u);
        EXPECT_EQ(bool(trace->error), cancelled);
        ASSERT_FALSE(trace->definition.empty());
        const auto &execution = trace->selected.query_id;
        ASSERT_FALSE(execution.empty());
        if (retry) {
            ASSERT_TRUE(trace->recovery);
            ASSERT_EQ(trace->recovery->completed.size(), 2u);
            auto lost = trace->selected;
            lost.attempt_id = 0;
            EXPECT_EQ(trace->selected.attempt_id, 1u);
            EXPECT_EQ(trace->recovery->invalidated, std::vector<TaskIdentity>{lost});
            EXPECT_EQ(trace->recovery->completed.front()->statistics.selected, std::vector<TaskIdentity>{lost});
            EXPECT_GT(trace->selection->generation, trace->recovery->completed.front()->generation);
            ASSERT_NO_FATAL_FAILURE(expect_released_lease(worker, lost));
        }
        const auto history = directory / "logs" / "query-history.log";
        // The injected outer failure must leave a successful Job in history.
        expect_execution_history(history, {trace->selected}, retry ? 2 : 1, retry ? 2 : 1, trace->definition,
            committed ? std::optional<std::string>(committed->sha256) : std::nullopt);
        const auto artifact = client.query_artifact(id);
        ASSERT_EQ(artifact.state(), status.state);
        if (success) {
            EXPECT_EQ(artifact.sha256(), committed->sha256);
            EXPECT_EQ(artifact.bytes(), committed->bytes);
            ASSERT_NO_FATAL_FAILURE(expect_published_cursor(client, id, artifact, filtered));
            if (remote) NetworkClient(worker.endpoint(), 3000).renew_result(
                worker.incarnation(), held_key(trace->selected), 60000);
        } else {
            EXPECT_TRUE(artifact.key().empty());
            EXPECT_TRUE(artifact.sha256().empty());
            EXPECT_EQ(artifact.bytes(), 0u);
            EXPECT_FALSE(artifact.sealed_empty());
            ASSERT_NO_FATAL_FAILURE(expect_no_cursor(client, id));
        }
        ASSERT_EQ(drain.drained.wait_for(5s), std::future_status::ready);
        EXPECT_EQ(published_file(directory, id).empty(), remote || cancelled);
        if (remote && !success) ASSERT_NO_FATAL_FAILURE(expect_released_lease(worker, trace->selected));
        release_fragment_request(client, id);
        if (remote) ASSERT_NO_FATAL_FAILURE(expect_released_lease(worker, trace->selected));
        EXPECT_TRUE(published_file(directory, id).empty());
        expect_service_history(history, id, execution, status.state);
        EXPECT_EQ(reads.authorizations.load(), 1u);
        EXPECT_EQ(reads.observations.load(), 1u);
        peer.expect_held();
        EXPECT_FALSE(fs::is_empty(journal));
        EXPECT_FALSE(manager->query_drained(execution));
        drain.drained.get()();
        ASSERT_NO_FATAL_FAILURE(peer.expect_released(execution, &worker, success));
        EXPECT_TRUE(manager->query_drained(execution));
        EXPECT_TRUE(fs::is_empty(journal));
        if (!success || remote) {
            const auto next = client.submit_plan(4, "followup", query, remote);
            ASSERT_NE(next, id);
            const auto followup = wait_terminal(client, next);
            ASSERT_EQ(followup.state, "succeeded") << followup.message;
            ASSERT_NO_FATAL_FAILURE(expect_published_cursor(client, next, client.query_artifact(next), filtered));
            if (remote) {
                ASSERT_EQ(next_retired.wait_for(5s), std::future_status::ready);
                ASSERT_EQ(next_trace->completions, 1u);
                EXPECT_EQ(next_trace->notifications, 1u);
                EXPECT_NE(next_trace->selected.query_id, execution);
                EXPECT_TRUE(published_file(directory, next).empty());
                NetworkClient(worker.endpoint(), 3000).renew_result(
                    worker.incarnation(), held_key(next_trace->selected), 60000);
            }
            release_fragment_request(client, next);
            if (remote) ASSERT_NO_FATAL_FAILURE(expect_released_lease(worker, next_trace->selected));
            EXPECT_TRUE(published_file(directory, next).empty());
        }
    }

    enum class BeforeDispatch {
        StaleSnapshot, StaleFragmentJob, CancelProduction, CancelFragment, CancelFragmentJob, DeniedFragmentJob,
        CancelOptimizedEmpty
    };

    void expect_before_dispatch(BeforeDispatch scenario) {
        using namespace std::chrono_literals;
        TableDefinition table({input("pinned", "(1,3)")}, fields);
        table.snapshot = SourceSnapshot{"fixed-table", 7, "file:///fixed.metadata.json", 11};
        auto query = projection(table);
        const bool folded = scenario == BeforeDispatch::CancelOptimizedEmpty;
        if (folded)
            query.native_blocks.front().filter = comparison_expression("=", integer_expression(1), integer_expression(0));
        const bool denied = scenario == BeforeDispatch::DeniedFragmentJob;
        const bool attached = denied || scenario == BeforeDispatch::CancelFragmentJob ||
            scenario == BeforeDispatch::StaleFragmentJob;
        const bool stale = scenario == BeforeDispatch::StaleSnapshot || scenario == BeforeDispatch::StaleFragmentJob;
        const bool cancel = !denied && !stale;
        if (stale) ++table.snapshot->snapshot_id; // Same table and revision, wrong snapshot in the reply.
        const auto journal = root / "journal";
        FixedReadPeer peer(journal, table);
        auto manager = std::make_shared<MetadataReadManager>(peer.endpoint);
        ReadTrace reads;
        auto trace = std::make_shared<PublicationTrace>();
        const auto sources = scoped_sources(peer, reads);
        const auto compiler = scoped_compiler(manager, sources, reads, trace);
        std::promise<void> ready;
        auto compiled = ready.get_future();
        std::atomic<bool> returned_after_cancel{false};
        const auto resolve = [&](const NativeQuery &plan, uint32_t partitions, const std::string &principal,
                const PlanningCheck &check, PlanningJobExecutor &jobs) -> CompiledQuery {
            auto result = [&]() -> CompiledQuery {
                if (attached || folded)
                    return compiler.compile_isolated_read(plan, partitions, principal, check, jobs, false);
                if (scenario != BeforeDispatch::CancelFragment)
                    return compiler(plan, partitions, principal, check, {}, {}, false, &jobs);
                // Test-only handoff. Keep the acquired scope outside the EP, as
                // QueryService does for a compiled read. Do not synthesize a Job.
                auto scope = manager->create();
                try {
                    const auto fixed = sources(plan, principal, SourceAccess::Read, check, scope);
                    CompiledQuery fragment(compile_fragment_read(plan, fixed, *runtime, partitions));
                    fragment.lifecycle = scope;
                    return fragment;
                } catch (...) {
                    scope->finish(false);
                    throw;
                }
            }();
            if (!cancel) return result;
            // Return a fully compiled, still-live read *after* cancellation.
            // The service must discard it and finish the scope without dispatch.
            validate_plan(result);
            if (!result.lifecycle || result.stages.size() != 1 ||
                result.stages.front().tasks.size() != (folded ? 0u : 1u) || !result.stages.front().exchanges.empty() ||
                bool(result.native_job) != (scenario != BeforeDispatch::CancelFragment) ||
                bool(result.native_job && result.native_job->fragment) != (attached || folded))
                throw std::logic_error("unexpected pre-dispatch read");
            std::promise<void> cancelled;
            auto notification = cancelled.get_future();
            auto subscription = check.subscribe([&] { cancelled.set_value(); });
            ready.set_value();
            returned_after_cancel = notification.wait_for(5s) == std::future_status::ready;
            return result;
        };

        const auto directory = root / "service";
        NetworkOptions network;
        network.aqe_enabled = false;
        ClusterQueryService service({"127.0.0.1", 0}, "127.0.0.1", directory, network, 60000,
            unexpected_read, {}, {}, {}, {}, {}, {}, {}, resolve);
        manager->activate([](const auto &, const auto &, auto) {
            throw std::logic_error("pre-dispatch read acquired a Worker participant");
        }, service.endpoint().str());
        ClusterClient client(service.endpoint(), 3000);
        const auto id = client.submit_plan(4, denied ? "denied" : "reader", query, false);
        if (cancel) {
            ASSERT_EQ(compiled.wait_for(10s), std::future_status::ready)
                << "read did not reach cancellation gate: " << client.query_artifact(id).detail();
            peer.expect_held();
            EXPECT_FALSE(fs::is_empty(journal));
            ASSERT_TRUE(client.cancel_query(id));
        }
        const auto status = wait_terminal(client, id);
        EXPECT_EQ(status.id, id);
        ASSERT_EQ(status.state, cancel ? "cancelled" : "failed") << status.message;
        EXPECT_EQ(status.phase, "planning");
        EXPECT_EQ(status.sqlstate, cancel ? "57014" : denied ? "42501" : "0A000");
        EXPECT_EQ(reads.authorizations.load(), 1u);
        EXPECT_EQ(reads.observations.load(), cancel && scenario != BeforeDispatch::CancelFragment ? 1u : 0u);
        EXPECT_EQ(trace->notifications, 0u);
        if (cancel) {
            EXPECT_TRUE(returned_after_cancel.load());
        } else if (stale) {
            EXPECT_NE(status.message.find("fixed read differs from bound source snapshot"), std::string::npos)
                << status.message;
        }
        if (denied) {
            peer.expect_no_read();
        } else {
            ASSERT_NO_FATAL_FAILURE(peer.expect_released());
        }
        EXPECT_TRUE(!fs::exists(journal) || fs::is_empty(journal));
        const auto artifact = client.query_artifact(id);
        EXPECT_EQ(artifact.state(), status.state);
        EXPECT_TRUE(artifact.key().empty());
        EXPECT_TRUE(artifact.sha256().empty());
        EXPECT_EQ(artifact.bytes(), 0u);
        EXPECT_FALSE(artifact.sealed_empty());
        const auto observed = client.observe();
        const auto found = std::find_if(observed.queries().begin(), observed.queries().end(),
            [&](const auto &entry) { return entry.id() == id; });
        ASSERT_NE(found, observed.queries().end());
        EXPECT_TRUE(found->execution_plan().empty());
        EXPECT_TRUE(found->events().empty());
        EXPECT_TRUE(found->stage_statistics().empty());
        for (const auto &entry : fs::recursive_directory_iterator(directory))
            EXPECT_NE(entry.path().extension(), ".parquet") << entry.path();
        client.release_query(id);
    }

    void compare_results(const NativeQuery &query, const TableCatalog &fixed, const Exchanges &exchanges,
            const std::string &expected_rows, JoinStrategy strategy = JoinStrategy::Auto) {
        compare_paths(query, fixed, expected_rows, strategy, exchanges, exchanges);
    }

    void compare_paths(const NativeQuery &query, const TableCatalog &fixed, const std::string &expected_rows,
            JoinStrategy strategy, const Exchanges &production_edges, const Exchanges &fragment_edges,
            std::optional<JoinRead> mode = {}) {
        auto full = production(query, fixed, strategy, mode);
        auto direct = compile_fragment_read(query, fixed, *runtime, 4, strategy);
        const auto slots = scalar_storage_schema(query.native_blocks.back().output_schema);
        EXPECT_EQ(result_schema(full.query), slots);
        EXPECT_EQ(result_schema(direct), slots);
        std::multiset<std::string> files, build;
        const auto &relations = query.relational->relations;
        for (size_t i = 0; i < relations.size(); ++i) {
            for (const auto &file : fixed.at(relations[i].table).files) {
                const auto uri = "file://" + fs::absolute(file).lexically_normal().string();
                files.insert(uri);
                if (strategy == JoinStrategy::BroadcastRight && i == 1) build.insert(uri);
            }
        }
        auto check_inputs = [&](const char *name, const ExecutionPlan &plan, const Exchanges &edges) {
            SCOPED_TRACE(name);
            expect_inputs(plan, files, build);
            if (strategy != JoinStrategy::Shuffle) return;
            if (query.native_blocks.front().materialized) {
                ASSERT_EQ(edges.size(), 1u);
                expect_shared_join(plan, *edges.begin());
            } else {
                expect_shuffled_join(plan, edges.size());
            }
        };
        check_inputs("production", full.query, production_edges);
        check_inputs("fragment", direct, fragment_edges);
        EXPECT_NO_THROW(expect_execution("production", full.query, production_edges, expected_rows, mode));
        EXPECT_NO_THROW(expect_execution("fragment", direct, fragment_edges, expected_rows, mode));
    }

    void compare_shared_join(TableDefinition table, uint64_t rows, const std::string &expected_rows) {
        // Give the production planner a bounded size estimate for the two
        // SinglePartition inputs. Optional exchange reuse stays disabled.
        table.snapshot = SourceSnapshot{"events", 1, "file:///fixture/events.metadata.json", 1};
        table.selected_file_rows = rows;
        const auto query = test::shared_join_query_fixture(table);
        compare_paths(query, {{"events", table}}, expected_rows, JoinStrategy::Shuffle,
            {ExchangeKind::Gather}, {ExchangeKind::Hash});
    }

    static void install_fragment_read(NativeJobExecution &owner, StageOutputTracker &outputs,
            std::shared_ptr<const ExecutionPlanSnapshot> &installed, uint32_t writer) {
        const auto initial = installed;
        const auto result = initial->plan().result_stage;
        const auto maps = outputs.materialization_snapshot(writer);
        ASSERT_TRUE(maps);
        AdaptivePlanState state(initial);
        AdaptiveOptimizationOptions rules;
        const auto &stages = initial->plan().stages;
        const auto &original = stages.back().tasks.at(0);
        const auto ports = original.input_ports.size();
        const bool paired = stages.size() == 3;
        const auto other = paired ? outputs.materialization_snapshot(stages.front().id) : nullptr;
        ASSERT_EQ(bool(other), paired);
        // Each map writes 32 bytes per bucket. Group and shared cases
        // have two maps. The two-table fixture has two and three maps.
        rules.target_bytes = paired ? 320 : 128 * ports;
        rules.coalesce_min_bytes = 1;
        const auto prepare = [&](bool allow) {
            return state.prepare_fragment_coalesce(result, maps, other, rules, nullptr,
                [allow](const auto &) { return allow; });
        };
        if (paired) {
            EXPECT_FALSE(state.prepare_fragment_coalesce(result, maps, nullptr, rules, nullptr, {}));
            EXPECT_THROW(state.prepare_fragment_coalesce(result, maps, maps, rules, nullptr, {}), std::runtime_error);
        }
        EXPECT_FALSE(prepare(false));
        EXPECT_EQ(state.validated_plan().snapshot(), initial);
        for (const auto &source : {maps, other}) {
            if (!source) continue;
            auto stale = prepare(true);
            ASSERT_TRUE(stale);
            const auto lost = source->statistics.stage_id;
            EXPECT_THROW(state.commit_revision(std::move(*stale), [](const auto &) { ADD_FAILURE(); },
                [&](uint32_t id) { return id == lost ? nullptr : outputs.materialization_snapshot(id); }),
                std::runtime_error);
            EXPECT_EQ(state.validated_plan().snapshot(), initial);
        }
        auto candidate = prepare(true);
        ASSERT_TRUE(candidate);
        EXPECT_THROW(owner.prepare_plan(candidate->proof()), std::invalid_argument);
        auto token = owner.prepare_fragment_read(*candidate);
        auto duplicate = owner.prepare_fragment_read(*candidate);
        state.commit_revision(std::move(*candidate), [&](const auto &revision) {
            const auto &next = revision.revision();
            outputs.replace_unstarted_tasks(next.plan(), next.revised_stages, &revision.proof());
            owner.install_plan(std::move(token));
        }, [&](uint32_t id) { return outputs.materialization_snapshot(id); });
        EXPECT_THROW(owner.install_plan(std::move(duplicate)), std::invalid_argument);
        installed = state.validated_plan().snapshot();
        ASSERT_NE(installed, initial);
        EXPECT_EQ(initial->plan().stages.back().tasks.size(), 4u);
        EXPECT_EQ(installed->plan().partition_count, 4u);
        EXPECT_EQ(outputs.materialization_snapshot(writer), maps);
        if (other) EXPECT_EQ(outputs.materialization_snapshot(stages.front().id), other);
        const auto &reader = installed->plan().stages.back();
        const auto &read = reader.shuffle_reads.at(0);
        EXPECT_EQ(read.tasks, (std::vector<uint32_t>{0, 2}));
        EXPECT_EQ(read.boundaries, (std::vector<uint32_t>{0, 2, 4}));
        ASSERT_EQ(reader.tasks.size(), 2u);
        for (const auto &task : reader.tasks) {
            ASSERT_EQ(task.input_ports.size(), ports);
            ASSERT_EQ(task.inputs.size(), ports);
            if (ports == 2) EXPECT_NE(task.input_ports[0].inputs, task.input_ports[1].inputs);
            for (const auto &port : task.input_ports) {
                ASSERT_EQ(port.inputs.size(), 1u);
                const auto &input = task.inputs.at(port.inputs.front());
                ASSERT_TRUE(input.shuffle && input.producer);
                const auto expected = std::find_if(original.input_ports.begin(), original.input_ports.end(),
                    [&](const auto &candidate) { return candidate.port == port.port; });
                ASSERT_NE(expected, original.input_ports.end());
                const auto &before = original.inputs.at(expected->inputs.at(0));
                ASSERT_TRUE(before.producer && before.shuffle);
                EXPECT_EQ(port.exchange, expected->exchange);
                EXPECT_EQ(input.producer->stage_id, before.producer->stage_id);
                EXPECT_EQ(input.producer->port, before.producer->port);
                EXPECT_EQ(input.producer->partition, task.id);
                EXPECT_EQ(input.shuffle->bucket_end, task.id + 2);
                EXPECT_EQ(input.shuffle->map_begin, 0u);
                EXPECT_EQ(input.shuffle->map_end, before.shuffle->map_end);
                if (!paired) EXPECT_EQ(input.shuffle->map_end, 2u);
            }
        }
        EXPECT_THROW(owner.before_begin(initial, result, 1, read.tasks), std::invalid_argument);
    }

    static TaskIdentity select_map(StageOutputTracker &outputs, const PlanStage &stage,
            uint32_t task, uint32_t attempt) {
        const auto &edge = stage.exchanges.at(0);
        ResultManifest receipt;
        receipt.identity = {outputs.query(), stage.id, task, attempt};
        for (uint32_t bucket = 0; bucket < edge.buckets; ++bucket) {
            auto &output = receipt.outputs.emplace_back();
            output.port = edge.port;
            output.partition = bucket;
            output.path = "/metadata/" + std::to_string(stage.id) + "-" + std::to_string(task) +
                "-" + std::to_string(attempt) + "-" + std::to_string(bucket);
            output.bytes = 32;
        }
        outputs.register_selected(test::selected_output(receipt));
        return receipt.identity;
    }

    enum class InstallStep { Outputs, Job };

    void interrupt_group_install(InstallStep step, bool cancel) {
        using namespace std::chrono_literals;
        auto table = pinned_file(input("first", "(1,2)"));
        table.files.push_back(input("second", "(1,3)"));
        NativePlanningOptions options;
        options.coalesce_fragment_result = true;
        const auto compiled = application->compile_fragment_job(grouped(table), {{"t", table}}, 4, [] {}, false, options);
        ASSERT_EQ(compiled.native_job->fragment->coalesce_result, compiled.result_stage);
        const auto initial = make_plan_snapshot_from_validation(compiled, "group-install", compiled.validation);
        auto outputs = std::make_shared<StageOutputTracker>(initial, initial->query(), initial->sha256(), root);
        const auto &writer = compiled.stages.front();
        const auto result = compiled.result_stage;
        ASSERT_EQ(writer.tasks.size(), 2u);
        for (const auto &task : writer.tasks) select_map(*outputs, writer, task.id, 0);
        outputs->commit(writer.id, 1);

        // Start from a retained producer. The real empty TaskSet completion
        // makes the Result ready. No remote task should be constructed.
        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker");
        worker.start();
        test::RegisteredWorkers workers({worker.endpoint()});
        NetworkSchedulingCallbacks callbacks;
        callbacks.check_cancelled = [] {};
        callbacks.submit_fenced = [](const auto &send) { send(); };
        callbacks.acquire_dispatch = [] { return std::make_shared<int>(1); };
        callbacks.prepare_task = [](RemoteTask task) { return task; };
        callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{}; };
        callbacks.confirm_result = [](const auto &, const auto &, const auto &, const auto &) -> PreparedTaskResult {
            throw std::logic_error("unexpected remote result");
        };
        callbacks.event = [](const auto &) {};
        auto scheduler = workers.scheduler()->create_query(initial->query(), {}, workers.scheduling(), callbacks);
        struct Observer final : NativeResultActionObserver {
            std::vector<std::exception_ptr> &errors;
            explicit Observer(std::vector<std::exception_ptr> &events) : errors(events) {}
            void finished(std::optional<NativeResultActionPublication> publication, std::exception_ptr error) override {
                EXPECT_FALSE(publication);
                errors.push_back(error);
            }
        };
        std::vector<std::exception_ptr> errors;
        auto job = std::make_shared<NativeJobCompilation>(*compiled.native_job);
        job->make_result_observer = [&](auto) { return std::make_unique<Observer>(errors); };
        NativeJobExecution owner(job, initial, outputs, AsyncLogFile{});
        struct Cleanup {
            TaskSchedulerQuery &scheduler;
            NativeJobExecution &owner;
            ~Cleanup() { scheduler.detach(); owner.close({}); }
        } cleanup{*scheduler, owner};
        scheduler->initialize();
        const auto history = root / "install-history.log";
        DAGScheduler dag(initial, *outputs, AsyncLogFile(history));
        DAGScheduler::Callbacks hooks;
        hooks.make_task = [](const auto &, const auto &) -> RemoteTask {
            throw std::logic_error("interrupted installation attempted to dispatch");
        };
        hooks.before_begin = [&](const auto &stage, auto round, const auto &missing) {
            owner.before_begin(initial, stage.id, round, missing);
        };
        hooks.committed = [&](auto stage, auto round) { owner.stage_completed(stage, round); };
        dag.submit_ready(*scheduler, hooks);
        const auto events = scheduler->wait_events(std::chrono::steady_clock::now() + 3s);
        ASSERT_EQ(events.size(), 1u);
        ASSERT_EQ(events.front().kind, TaskSetEventKind::Completed);
        dag.handle_events(*scheduler, hooks, events, {});
        scheduler->acknowledge_events();
        const auto selected = [&](uint32_t id) { return outputs->materialization_snapshot(id); };
        const auto maps = selected(writer.id);
        AdaptivePlanState state(initial);
        AdaptiveOptimizationOptions rules;
        rules.target_bytes = 128;
        rules.coalesce_min_bytes = 1;
        auto candidate = state.prepare_fragment_coalesce(result, maps, nullptr, rules, nullptr, {});
        ASSERT_TRUE(candidate);
        const auto proposed = candidate->revision().snapshot;
        auto token = owner.prepare_fragment_read(*candidate);
        const auto failure = cancel ? std::make_exception_ptr(Cancelled()) :
            std::make_exception_ptr(std::runtime_error("interrupted fragment installation"));
        hooks.prepare = [&](uint32_t stage) {
            if (stage != result) throw std::logic_error("unexpected installation target");
            state.commit_revision(std::move(*candidate), [&](const auto &installation) {
                const auto &next = installation.revision();
                dag.replace_unstarted_tasks(next.snapshot, next.revised_stages, [&] {
                    outputs->replace_unstarted_tasks(next.plan(), next.revised_stages, &installation.proof());
                    if (step == InstallStep::Outputs) std::rethrow_exception(failure);
                    owner.install_plan(std::move(token));
                    std::rethrow_exception(failure);
                });
            }, selected);
        };
        try {
            dag.submit_ready(*scheduler, hooks);
            FAIL() << "partial installation returned success";
        } catch (...) {
            ASSERT_EQ(std::current_exception(), failure);
        }
        EXPECT_EQ(state.validated_plan().snapshot(), initial);
        // Probe the Job's actual snapshot without attempting another installation.
        auto probe = state.prepare_fragment_coalesce(result, maps, nullptr, rules, nullptr, {});
        ASSERT_TRUE(probe);
        if (step == InstallStep::Job) {
            EXPECT_THROW(owner.prepare_fragment_read(*probe), std::invalid_argument);
        } else {
            EXPECT_NO_THROW(owner.prepare_fragment_read(*probe));
        }
        EXPECT_EQ(selected(writer.id), maps);
        EXPECT_EQ(outputs->missing(result), (std::vector<uint32_t>{0, 2}));
        EXPECT_FALSE(outputs->ready(result));
        EXPECT_FALSE(owner.job());
        EXPECT_FALSE(dag.finished());
        EXPECT_THROW(dag.replace_unstarted_tasks(proposed, {result}, [] { ADD_FAILURE(); }), std::runtime_error);
        EXPECT_THROW(dag.submit_ready(*scheduler, hooks), std::runtime_error);
        try {
            scheduler->submit_tasks({result, 1}, {});
            FAIL() << "abandoned scheduler accepted a new TaskSet";
        } catch (const std::runtime_error &error) {
            EXPECT_NE(std::string(error.what()).find("scheduler stopped"), std::string::npos);
        }
        EXPECT_EQ(scheduler->last_stage_round(result), 0u);
        EXPECT_TRUE(errors.empty());
        scheduler->detach();
        owner.close(failure);
        EXPECT_EQ(errors, (std::vector<std::exception_ptr>{failure}));
        drain_logging();
        std::ifstream log(history);
        ASSERT_TRUE(log.is_open());
        size_t aborted = 0;
        for (std::string line; std::getline(log, line);) {
            if (line.find(R"("event":"stage_state")") == std::string::npos ||
                line.find("\"stage_id\":" + std::to_string(result) + ",") == std::string::npos) continue;
            EXPECT_NE(line.find(cancel ? R"("state":"cancelled")" : R"("state":"failed")"), std::string::npos)
                << line;
            ++aborted;
        }
        EXPECT_EQ(aborted, 1u);
        outputs->retire();
        outputs->release();
    }

    void expect_writer_recovery(const CompiledQuery &compiled, bool collection) {
        struct Observer final : NativeResultActionObserver {
            void finished(std::optional<NativeResultActionPublication>, std::exception_ptr) override {}
        };
        const auto snapshot = make_plan_snapshot_from_validation(compiled, "writer-roles", compiled.validation);
        auto outputs = std::make_shared<StageOutputTracker>(snapshot, snapshot->query(), snapshot->sha256(), root);
        auto job = std::make_shared<NativeJobCompilation>(*compiled.native_job);
        // The source namespace and vector order need not coincide with EP stage IDs.
        const auto writer_index = compiled.stages.size() - 2;
        const auto &writer = compiled.stages.at(writer_index);
        ASSERT_EQ(job->stages.at(writer_index).execution_stage, writer.id);
        auto &parents = job->stages.back().parents;
        const bool paired = job->fragment->coalesce_result && writer_index == 1;
        ASSERT_EQ(parents.size(), paired ? 2u : 1u);
        const auto mapped = std::find(parents.begin(), parents.end(), job->stages[writer_index].id);
        ASSERT_NE(mapped, parents.end());
        *mapped = 41;
        job->stages[writer_index].id = 41;
        job->result_stage = job->stages.back().id = 72;
        std::reverse(job->stages.begin(), job->stages.end());
        job->make_result_observer = [](auto) { return std::make_unique<Observer>(); };
        std::shared_ptr<SingleResultListener> listener;
        if (job->fragment->coalesce_result) {
            listener = std::make_shared<SingleResultListener>();
            listener->pause = false;
            job->make_listener = [listener] { return listener; };
        }
        std::vector<bool> roles;
        job->make_metrics_completion = [&] {
            return [&](const TaskSpec &, const ResultManifest &, bool result) {
                roles.push_back(result);
                return [] { return true; };
            };
        };
        NativeJobExecution owner(job, snapshot, outputs, AsyncLogFile{});
        struct Close {
            NativeJobExecution &owner;
            ~Close() { owner.close({}); }
        } close{owner};
        const auto select = [&](const PlanStage &stage, uint32_t task, uint32_t attempt) {
            return select_map(*outputs, stage, task, attempt);
        };
        const auto metric = [&](TaskIdentity identity) {
            TaskSpec spec;
            spec.identity = identity;
            ResultManifest receipt;
            receipt.identity = identity;
            receipt.metrics.emplace_back();
            EXPECT_TRUE(owner.prepare_task_metrics(spec, receipt)());
        };
        std::map<uint32_t, std::shared_ptr<const Materialization>> upstream;
        for (size_t i = 0; i < writer_index; ++i) {
            const auto &scan = compiled.stages[i];
            std::vector<uint32_t> ids;
            for (const auto &task : scan.tasks) ids.push_back(task.id);
            owner.before_begin(snapshot, scan.id, 1, ids);
            for (auto id : ids) select(scan, id, 0);
            outputs->commit(scan.id, 1);
            owner.stage_completed(scan.id, 1);
            auto materialized = outputs->materialization_snapshot(scan.id);
            ASSERT_TRUE(materialized);
            upstream.emplace(scan.id, std::move(materialized));
        }
        std::vector<uint32_t> maps;
        for (const auto &task : writer.tasks) maps.push_back(task.id);
        ASSERT_GE(maps.size(), 2u);
        owner.before_begin(snapshot, writer.id, 1, maps);
        const auto first = select(writer, maps.front(), 0);
        metric(first);
        const auto second = maps.at(1);
        const auto lost = select(writer, second, 0);
        for (size_t i = 2; i < maps.size(); ++i) select(writer, maps[i], 0);
        outputs->commit(writer.id, 1);
        owner.stage_completed(writer.id, 1);
        EXPECT_FALSE(owner.job());
        auto installed = snapshot;
        if (job->fragment->coalesce_result) {
            ASSERT_NO_FATAL_FAILURE(install_fragment_read(owner, *outputs, installed, writer.id));
        }
        std::vector<uint32_t> readers;
        for (const auto &task : installed->plan().stages.back().tasks) readers.push_back(task.id);
        owner.before_begin(installed, compiled.result_stage, 1, readers);
        const auto original = owner.job();
        ASSERT_TRUE(original);
        ASSERT_TRUE(outputs->invalidate(lost));
        owner.before_begin(installed, writer.id, 2, {second});
        EXPECT_THROW(owner.stage_completed(writer.id, 1), std::invalid_argument);
        metric(select(writer, second, 1));
        outputs->commit(writer.id, 2);
        owner.stage_completed(writer.id, 2);
        EXPECT_FALSE(outputs->invalidate(lost));
        for (const auto &[stage, original_output] : upstream)
            EXPECT_EQ(outputs->materialization_snapshot(stage), original_output);
        EXPECT_EQ(outputs->find(writer.id, first.task_id)->local.identity, first);
        EXPECT_EQ(outputs->find(writer.id, second)->local.identity.attempt_id, 1u);
        owner.before_begin(installed, compiled.result_stage, 2, readers);
        EXPECT_EQ(owner.job(), original);
        metric({snapshot->query(), compiled.result_stage, readers.front(), 1});
        EXPECT_EQ(roles, (std::vector<bool>{collection, collection, true}));
        if (listener) {
            // Exercise publication against the repaired sparse domain. A
            // receipt's position is not its Task ID or its original bucket.
            for (auto task : readers) {
                ResultManifest result;
                result.identity = {snapshot->query(), compiled.result_stage, task, 1};
                auto &file = result.outputs.emplace_back();
                file.port = compiled.result_port;
                file.path = "/metadata/result-" + std::to_string(task);
                file.bytes = 32;
                outputs->register_selected(test::selected_output(result));
            }
            outputs->commit(compiled.result_stage, 2);
            owner.stage_completed(compiled.result_stage, 2);
            const auto materialized = outputs->materialization_snapshot(compiled.result_stage);
            ASSERT_TRUE(materialized);
            EXPECT_EQ(materialized->statistics.plan_sha256, snapshot->sha256());
            EXPECT_THROW(owner.prepare_result(snapshot, materialized), std::invalid_argument);
            owner.prepare_result(installed, materialized);
            owner.published(fingerprint_bytes("sparse result"), true);
            ASSERT_FALSE(owner.action_failure());
            ASSERT_EQ(listener->receipts.size(), 2u);
            for (size_t i = 0; i < 2; ++i) {
                const auto &receipt = listener->receipts[i];
                EXPECT_EQ(receipt.definition, installed);
                EXPECT_EQ(receipt.output_id, i);
                EXPECT_EQ(receipt.stage_round, 2u);
                ASSERT_TRUE(receipt.selected);
                EXPECT_EQ(receipt.selected->identity.task_id, 2 * i);
                EXPECT_EQ(receipt.selected->identity.attempt_id, 1u);
                EXPECT_TRUE(receipt.remote);
            }
            owner.close({});
        } else {
            owner.close(std::make_exception_ptr(Cancelled()));
        }
        outputs->retire();
        outputs->release();
    }

    TableCatalog join_inputs() {
        // Key 1 matches across both files on both sides. Keys 3 and 4 have no
        // counterpart, and ordinary equality must not match the two NULL keys.
        return {
            {"orders", TableDefinition({input("o1", "(1,5),(2,3),(3,11)"),
                input("o2", "(1,7),(NULL,8)")}, fields)},
            {"customers", TableDefinition({input("c1", "(1,10),(2,20)"),
                input("c2", "(1,10),(NULL,9),(4,40)")}, fields)}};
    }

    void compare_join(JoinStrategy strategy, const Exchanges &exchanges, std::optional<JoinRead> mode = {}) {
        const auto tables = join_inputs();
        auto query = test::join_query_fixture(tables, "orders", "customers");
        test::query_outputs(query, {{"amount", test::query_column(query, 1, "v")},
            {"region", test::query_column(query, 2, "v")}});
        compare_paths(query, tables,
            "SELECT * FROM (VALUES (5,10),(5,10),(7,10),(7,10),(3,20)) t(amount,region)",
            strategy, exchanges, exchanges, mode);
    }

    void compare_grouped_join(GroupBy grouping, const Exchanges &exchanges, const std::string &expected_rows) {
        auto tables = join_inputs();
        // Customer 2 now contributes to both regions. Region 10 spans two
        // customer keys, while customer 1 still has four matching pairs.
        tables.at("customers").files.push_back(input("c3", "(2,10)"));
        const auto query = joined_group(tables, grouping);
        compare_results(query, tables, exchanges, expected_rows, JoinStrategy::Shuffle);
    }
};

// Only this suite runs under hdfs_fixture.py. The journal adapter keeps
// Catalog records outside both service roots, including across role restarts.
class NativeFragmentArchive : public NativeReadExecutionComparison {
protected:
    using Fault = test::FragmentArchiveJournal::Fault;
    using Event = test::FragmentArchiveJournal::Event;
    enum class Scenario { Reopen, Pending, LostAck, Expired };
    enum class Layout { Single, Pair, FilteredMiddle };

    struct ArchivedOutput {
        TaskIdentity task;
        fs::path path, object;
        wire::ArchivedResultRecord record;
    };

    static void expect_journal(const std::vector<Event> &events, const std::vector<ArchivedOutput> &files,
            const std::string &id, bool committed) {
        // Retains may overlap. Each file must be confirmed before the whole
        // pending manifest, then archived in manifest order before commit.
        ASSERT_EQ(events.size(), 3 * files.size() + 1 + size_t(committed));
        const auto boundary = 2 * files.size();
        std::map<std::string, std::vector<std::string>> uploads;
        for (size_t i = 0; i < boundary; ++i) uploads[events[i].second].push_back(events[i].first);
        EXPECT_EQ(uploads.size(), files.size());
        EXPECT_EQ(events[boundary], Event("pending", id));
        for (size_t i = 0; i < files.size(); ++i) {
            const auto key = held_key(files[i].task);
            EXPECT_EQ(uploads[key], (std::vector<std::string>{"intent", "confirmed"}));
            EXPECT_EQ(events[boundary + 1 + i], Event("archived", key));
        }
        if (committed) EXPECT_EQ(events.back(), Event("committed", id));
    }

    static void expect_archive(const wire::StoredQueryResult &history, WorkerServer &worker,
            const std::string &incarnation, const std::vector<ArchivedOutput> &files) {
        ASSERT_FALSE(files.empty());
        ASSERT_EQ(size_t(history.files_size()), files.size());
        std::ostringstream marker;
        marker << "LEMO_REMOTE_RESULT 1\n" << std::quoted(files.front().task.query_id) << ' ' << files.size() << '\n';
        for (size_t i = 0; i < files.size(); ++i) {
            const auto &output = files[i];
            const auto &entry = history.files(static_cast<int>(i));
            const auto &archive = output.record;
            const auto key = held_key(output.task);
            SCOPED_TRACE(key);
            EXPECT_EQ(protobuf::from_wire(entry.identity()), output.task);
            EXPECT_EQ(entry.output(), 0u);
            EXPECT_EQ(protobuf::from_wire(entry.owner()).str(), worker.endpoint().str());
            EXPECT_EQ(entry.incarnation(), incarnation);
            EXPECT_EQ(entry.worker_id(), worker.worker_id());
            EXPECT_EQ(entry.key(), key);
            EXPECT_EQ(archive.key(), key);
            EXPECT_EQ(archive.worker_id(), worker.worker_id());
            EXPECT_EQ(archive.query_id(), output.task.query_id);
            EXPECT_TRUE(archive.confirmed());
            EXPECT_FALSE(archive.pending_publication());
            EXPECT_EQ(archive.expires_at_ms(), history.expires_at_ms());
            EXPECT_EQ(archive.uri(), "hdfs://warehouse/results/" + incarnation + "/" + key + ".parquet");
            ASSERT_TRUE(fs::is_regular_file(output.object));
            const auto fingerprint = fingerprint_local_file(output.object);
            EXPECT_EQ(entry.bytes(), fingerprint.bytes);
            EXPECT_EQ(entry.sha256(), fingerprint.sha256);
            EXPECT_EQ(archive.bytes(), fingerprint.bytes);
            EXPECT_EQ(archive.sha256(), fingerprint.sha256);
            append_remote_output(marker, worker, output.task, fingerprint);
        }
        const auto manifest = fingerprint_bytes(marker.str());
        EXPECT_EQ(history.bytes(), manifest.bytes);
        EXPECT_EQ(history.sha256(), manifest.sha256);
    }

    void archive_fragment(Scenario scenario, Layout layout = Layout::Single) {
        using namespace std::chrono_literals;
        const bool pending = scenario == Scenario::Pending;
        const bool lost_ack = scenario == Scenario::LostAck;
        const bool expired = scenario == Scenario::Expired;
        const bool multiple = layout != Layout::Single;
        const bool gap = layout == Layout::FilteredMiddle;
        const auto *warehouse = std::getenv("LEMO_TEST_HDFS_ROOT");
        ASSERT_TRUE(warehouse && *warehouse);
        auto table = pinned_file(input("first", multiple ? "(NULL,2)" : "(NULL,2),(1,3),(1,3),(4,0)"));
        if (gap) table.files.push_back(input("middle", "(4,0),(5,NULL)"));
        if (multiple) table.files.push_back(input("last", "(1,3),(1,3)"));
        const auto query = projection(table);
        const auto catalog = root / "catalog";
        test::FragmentArchiveJournal journals(catalog, pending ? Fault::BeforeCommit :
            lost_ack ? Fault::AfterCommit : Fault::None);
        FixedReadPeer peer(root / "journal", table);
        auto manager = std::make_shared<MetadataReadManager>(peer.endpoint);
        ReadTrace reads;
        auto trace = std::make_shared<PublicationTrace>();
        trace->expected_tasks = gap ? 3 : multiple ? 2 : 1;
        auto retired = trace->retired.get_future();
        const auto compiler = scoped_compiler(manager, scoped_sources(peer, reads), reads, trace);
        std::atomic<unsigned> plans{0};
        const auto resolve = [&](const NativeQuery &plan, uint32_t partitions, const std::string &principal,
                const PlanningCheck &check, PlanningJobExecutor &jobs) {
            if (++plans != 1) throw std::logic_error("recovery attempted to recompile a fragment");
            auto job = compiler.compile_isolated_read(plan, partitions, principal, check, jobs, false);
            observe_scoped_job(job, trace, PublicationCase::RemoteRows, true);
            return job;
        };
        const auto start_master = [&](Endpoint bind) {
            QueryConsumptionOptions consumption;
            consumption.sweep_ms = 100;
            consumption.journal = journals.make(false);
            NetworkOptions options;
            options.aqe_enabled = false;
            return std::make_unique<ClusterQueryService>(bind, "127.0.0.1", root / "master", options, 60000,
                unexpected_read, consumption, ClusterReadContextResolver{}, std::vector<ClusterCatalogSource>{},
                ClusterWriteResolver{}, ClusterNativeDescribeResolver{}, ClusterSchemaResolver{},
                ClusterWriteReceiptResolver{}, resolve);
        };
        const auto start_worker = [&](Endpoint bind) {
            auto worker = std::make_unique<WorkerServer>(bind, "127.0.0.1", root / "worker", journals.make(true));
            worker->start();
            return worker;
        };

        std::string id, token, incarnation, worker_id;
        Endpoint master_address, worker_address;
        wire::StoredQueryResult history;
        std::vector<ArchivedOutput> files;
        fs::path history_path;
        std::vector<Event> sequence;
        {
            auto master = start_master({"127.0.0.1", 0});
            DeferredDrain drain(*manager, *master);
            auto worker = start_worker({"127.0.0.1", 0});
            master_address = master->endpoint();
            worker_address = worker->endpoint();
            incarnation = worker->incarnation();
            worker_id = worker->worker_id();
            WorkerRegistration membership(master_address, *worker, 50);
            ASSERT_NO_FATAL_FAILURE(wait_registered(*worker));
            ClusterClient client(master_address, 3000);
            // Ordinary SubmitPlan must also use remote delivery with a journal.
            id = client.submit_plan(4, "reader", query, scenario != Scenario::Reopen);
            const auto status = wait_terminal(client, id);
            ASSERT_EQ(retired.wait_for(5s), std::future_status::ready);
            ASSERT_EQ(status.state, pending || lost_ack ? "failed" : "succeeded") << status.message;
            ASSERT_EQ(trace->completions, 1u);
            ASSERT_TRUE(trace->selection);
            EXPECT_EQ(trace->notifications, pending || lost_ack ? 0u : 1u);
            EXPECT_TRUE(published_file(root / "master", id).empty());
            const auto &stats = trace->selection->statistics;
            std::vector<TaskIdentity> outputs;
            for (uint32_t task = 0; task < trace->expected_tasks; ++task)
                outputs.push_back({stats.query_id, stats.stage_id, task, 0});
            ASSERT_TRUE(std::is_permutation(outputs.begin(), outputs.end(), stats.selected.begin(), stats.selected.end()));
            history_path = catalog / "result-history" / (id + ".pb");
            ASSERT_TRUE(history.ParseFromString(durable_metadata::read(history_path)));
            EXPECT_EQ(history.committed(), !pending);
            EXPECT_EQ(history.query_id(), id);
            EXPECT_EQ(history.principal(), "reader");
            EXPECT_FALSE(history.sealed_empty());
            EXPECT_GT(history.expires_at_ms(), durable_metadata::now_ms());
            for (const auto &task : outputs) {
                const auto key = held_key(task);
                const auto receipt = catalog / "retained-results" / (key + ".pb");
                const auto object = fs::path(warehouse) / "results" / incarnation / (key + ".parquet");
                if (gap && task.task_id == 1) {
                    EXPECT_FALSE(fs::exists(receipt));
                    EXPECT_FALSE(fs::exists(object));
                    ASSERT_NO_FATAL_FAILURE(expect_released_lease(*worker, task));
                    continue;
                }
                files.push_back({task, receipt, object, {}});
                ASSERT_TRUE(files.back().record.ParseFromString(durable_metadata::read(receipt)));
            }
            sequence = journals.events();
            ASSERT_NO_FATAL_FAILURE(expect_journal(sequence, files, id, !pending));
            ASSERT_NO_FATAL_FAILURE(expect_archive(history, *worker, incarnation, files));
            token = protobuf::from_wire(history.result_descriptor()).token;
            ASSERT_FALSE(token.empty());
            ASSERT_FALSE(trace->definition.empty());
            ASSERT_NO_FATAL_FAILURE(expect_execution_history(root / "master" / "logs" / "query-history.log",
                outputs, 1, 1, trace->definition, history.sha256()));
            if (pending || lost_ack) {
                EXPECT_EQ(status.phase, "publication");
                EXPECT_EQ(status.sqlstate, "08007");
                EXPECT_NE(status.message.find(pending ? "injected failure before archive commit" :
                    "injected lost archive commit acknowledgement"), std::string::npos);
                ASSERT_NO_FATAL_FAILURE(expect_no_cursor(client, id));
            } else {
                const auto artifact = client.query_artifact(id);
                EXPECT_EQ(artifact.key(), token);
                EXPECT_EQ(artifact.bytes(), history.bytes());
                EXPECT_EQ(artifact.sha256(), history.sha256());
                ASSERT_NO_FATAL_FAILURE(expect_published_cursor(client, id, artifact, false, "published-reader", multiple));
                release_fragment_request(client, id);
                EXPECT_NE(client.diagnostics().find("LEMO_DETACHED_RESULTS 1 1"), std::string::npos);
                EXPECT_EQ(journals.events(), sequence);
                for (const auto &file : files) EXPECT_TRUE(fs::is_regular_file(file.object));
            }
            // Publication failures happen after the read has succeeded.
            // Forward the actual Worker close only after checking the archive.
            ASSERT_EQ(drain.drained.wait_for(5s), std::future_status::ready);
            peer.expect_held();
            EXPECT_FALSE(manager->query_drained(stats.query_id));
            drain.drained.get()();
            ASSERT_NO_FATAL_FAILURE(peer.expect_released(stats.query_id, worker.get(), true));
            EXPECT_TRUE(manager->query_drained(stats.query_id));
        }

        // Each case owns a fresh service root. Its small append-only history
        // spans both boots, even though their execution directories differ.
        drain_logging();
        const auto log = root / "master" / "logs" / "query-history.log";
        const auto first_boot = fs::file_size(log);
        ASSERT_GT(first_boot, 0u);

        // Both services are stopped. Seed exactly the persisted states that
        // distinguish a deadline from a handoff interrupted between files.
        if (pending && multiple) {
            ASSERT_EQ(files.size(), 2u);
            const auto &last = files.back();
            const auto confirmed = journals.confirmed(held_key(last.task));
            ASSERT_EQ(confirmed.uri(), last.record.uri());
            ASSERT_EQ(confirmed.sha256(), last.record.sha256());
            ASSERT_TRUE(confirmed.confirmed() && confirmed.pending_publication());
            ASSERT_EQ(confirmed.expires_at_ms(), 0u);
            durable_metadata::write(last.path, confirmed.SerializeAsString());
        }
        if (expired) {
            const auto past = durable_metadata::now_ms() - 1;
            history.set_expires_at_ms(past);
            durable_metadata::write(history_path, history.SerializeAsString());
            for (auto &file : files) {
                file.record.set_expires_at_ms(past);
                durable_metadata::write(file.path, file.record.SerializeAsString());
            }
        }
        // Restoring a result must need neither the input files nor a new
        // read transaction. These files belong solely to this fixture.
        for (const auto &path : table.files) ASSERT_TRUE(fs::remove(path));
        auto master = start_master(master_address);
        ClusterClient client(master->endpoint(), 3000);
        const auto observed = client.observe();
        const auto restored_query = std::find_if(observed.queries().begin(), observed.queries().end(),
            [&](const auto &entry) { return entry.id() == id; });
        ASSERT_NE(restored_query, observed.queries().end());
        EXPECT_TRUE(restored_query->execution_plan().empty());
        EXPECT_EQ(restored_query->started_ms(), 0u);
        if (pending) {
            // With no registered owner yet the interrupted query cannot be
            // forgotten. Its Worker receipt alone does not authorize a cursor.
            const auto interrupted = wait_terminal(client, id);
            ASSERT_EQ(interrupted.state, "failed");
            EXPECT_NE(interrupted.message.find("interrupted before durable completion"), std::string::npos);
            ASSERT_NO_FATAL_FAILURE(expect_no_cursor(client, id));
            EXPECT_TRUE(fs::is_regular_file(history_path));
        }
        auto worker = start_worker(worker_address);
        EXPECT_EQ(worker->worker_id(), worker_id);
        EXPECT_NE(worker->incarnation(), incarnation);
        WorkerRegistration membership(master_address, *worker, 50);
        ASSERT_NO_FATAL_FAILURE(wait_registered(*worker));
        // Installation on the Worker precedes the heartbeat that makes this
        // incarnation eligible for current_result_owner on the Master.
        std::ostringstream alive;
        alive << std::quoted(worker_id) << " alive " << std::quoted(worker->incarnation());
        const auto registration_deadline = std::chrono::steady_clock::now() + 5s;
        while (client.diagnostics().find(alive.str()) == std::string::npos) {
            ASSERT_LT(std::chrono::steady_clock::now(), registration_deadline) << alive.str();
            std::this_thread::sleep_for(10ms);
        }
        if (pending || expired) {
            const auto until = std::chrono::steady_clock::now() + 10s;
            const auto retained = [](const ArchivedOutput &file) {
                return fs::exists(file.path) || fs::exists(file.object);
            };
            while (fs::exists(history_path) || std::any_of(files.begin(), files.end(), retained) ||
                    client.diagnostics().find("LEMO_QUERIES 1 0") == std::string::npos) {
                ASSERT_LT(std::chrono::steady_clock::now(), until) << "archive cleanup did not drain";
                std::this_thread::sleep_for(20ms);
            }
            const auto events = journals.events();
            ASSERT_GT(events.size(), sequence.size());
            EXPECT_EQ(events.back(), Event("erase-query", id));
            EXPECT_EQ(std::count(events.begin(), events.end(), Event("erase-query", id)), 1);
            for (const auto &file : files) {
                const auto key = held_key(file.task);
                SCOPED_TRACE(key);
                const auto erased = Event("erase-file", key);
                EXPECT_EQ(std::count(events.begin(), events.end(), erased), 1);
                const auto discard = std::find(events.begin(), events.end(), Event("discard", key));
                // An upload-only receipt can already have been reaped before
                // the Master reaches that key. A live archive needs a discard.
                if (pending && file.task == files.front().task)
                    EXPECT_LT(discard, std::find(events.begin(), events.end(), erased));
                if (expired) EXPECT_EQ(discard, events.end());
                ASSERT_NO_FATAL_FAILURE(expect_released_lease(*worker, file.task));
            }
            try {
                (void)client.open_result(id, "after-cleanup", {2, 4096});
                FAIL() << "removed result admitted a reader";
            } catch (const std::exception &error) {
                EXPECT_NE(std::string(error.what()).find("unknown query"), std::string::npos) << error.what();
            }
        } else {
            const auto restored = client.query_artifact(id);
            ASSERT_EQ(restored.state(), "succeeded") << restored.detail();
            EXPECT_EQ(restored.key(), token);
            EXPECT_EQ(restored.bytes(), history.bytes());
            EXPECT_EQ(restored.sha256(), history.sha256());
            ASSERT_NO_FATAL_FAILURE(expect_published_cursor(client, id, restored, false, "recovered-reader", multiple));
            release_fragment_request(client, id);
            EXPECT_NE(client.diagnostics().find("LEMO_DETACHED_RESULTS 1 1"), std::string::npos);
            EXPECT_EQ(durable_metadata::read(history_path), history.SerializeAsString());
            EXPECT_EQ(journals.events(), sequence);
            for (const auto &file : files) {
                SCOPED_TRACE(held_key(file.task));
                EXPECT_EQ(durable_metadata::read(file.path), file.record.SerializeAsString());
                const auto fingerprint = fingerprint_local_file(file.object);
                EXPECT_EQ(fingerprint.bytes, file.record.bytes());
                EXPECT_EQ(fingerprint.sha256, file.record.sha256());
            }
        }
        // Cursor activity may append service events. Recovery must not
        // register another Job, schedule a Stage or finish another attempt.
        drain_logging();
        ASSERT_GE(fs::file_size(log), first_boot);
        std::ifstream resumed(log, std::ios::binary);
        resumed.seekg(static_cast<std::streamoff>(first_boot));
        ASSERT_TRUE(resumed.good());
        for (std::string line; std::getline(resumed, line);) {
            EXPECT_EQ(line.find(R"("component":"native_job")"), std::string::npos) << line;
            EXPECT_EQ(line.find(R"("event":"stage_state")"), std::string::npos) << line;
            EXPECT_EQ(line.find(R"("event":"attempt_state")"), std::string::npos) << line;
        }
        EXPECT_TRUE(resumed.eof());
        EXPECT_EQ(plans.load(), 1u);
        EXPECT_EQ(reads.authorizations.load(), 1u);
        EXPECT_EQ(reads.observations.load(), 1u);
        EXPECT_EQ(trace->completions, 1u);
        EXPECT_EQ(trace->notifications, pending || lost_ack ? 0u : 1u);
    }
};

TEST_F(NativeFragmentArchive, SubmitPlanDetachesAndReopensOnReplacementWorker) {
    archive_fragment(Scenario::Reopen);
}

TEST_F(NativeFragmentArchive, PendingHistoryDiscardsArchivedFileAfterRestart) {
    archive_fragment(Scenario::Pending);
}

TEST_F(NativeFragmentArchive, LostCommitReplyRecoversDurableSuccessWithoutReexecution) {
    archive_fragment(Scenario::LostAck);
}

TEST_F(NativeFragmentArchive, ExpiredHistoryRetiresObjectAndBothRecords) {
    archive_fragment(Scenario::Expired);
}

TEST_F(NativeFragmentArchive, RestoresManifestOrderAcrossAnEmptyMiddleTask) {
    archive_fragment(Scenario::Reopen, Layout::FilteredMiddle);
}

TEST_F(NativeFragmentArchive, PendingRestartRetiresOneArchivedFileAndOneConfirmedUpload) {
    archive_fragment(Scenario::Pending, Layout::Pair);
}

TEST_F(NativeFragmentArchive, LostCommitReplyReopensBothOutputsWithoutSourceFiles) {
    archive_fragment(Scenario::LostAck, Layout::Pair);
}

TEST_F(NativeFragmentArchive, ExpiryRemovesBothFilesBeforeQueryHistory) {
    archive_fragment(Scenario::Expired, Layout::Pair);
}

TEST_F(NativeReadExecutionComparison, EmptyFragmentPublishesLocalSchemaReceiptWithoutAttempts) {
    const auto table = pinned_file(root / "never-opened.parquet");
    auto query = projection(table);
    query.native_blocks.front().filter = comparison_expression("=", integer_expression(1), integer_expression(0));
    const auto compiled = application->compile_fragment_job(query, {{"t", table}}, 4, [] {});
    expect_empty_delivery(compiled, expected);
}

TEST_F(NativeReadExecutionComparison, SameFragmentWithAndWithoutJobPreservesNullAndDuplicates) {
    compare_fragment_job("(NULL,2),(1,3),(1,3),(4,0)",
        "SELECT * FROM (VALUES (NULL,2,2),(1,3,3),(1,3,3)) t(k,a,b)");
}

TEST_F(NativeReadExecutionComparison, SameFragmentWithAndWithoutJobKeepsFilteredSchema) {
    compare_fragment_job("(1,0),(2,NULL)", "SELECT NULL::BIGINT k, NULL::BIGINT a, NULL::BIGINT b WHERE FALSE");
}

TEST_F(NativeReadExecutionComparison, FragmentJobReadsAllPackedOccurrencesInOneTask) {
    auto table = pinned_file(input("packed-a", "(NULL,2),(1,3)"));
    table.files.push_back(input("packed-b", "(4,7),(5,0)"));
    table.files.push_back(table.files.front());
    for (const auto &file : table.files) {
        auto &stats = table.file_statistics[file.string()];
        stats.rows = 2;
        stats.data_bytes = fs::file_size(file);
    }
    const auto job = application->compile_fragment_job(projection(table), {{"t", table}}, 1, [] {});
    const auto &tasks = job.stages.at(0).tasks;
    ASSERT_EQ(tasks.size(), 1u);
    ASSERT_EQ(tasks.front().inputs.size(), 3u);
    expect_local_delivery("packed", job,
        "SELECT * FROM (VALUES (NULL,2,2),(1,3,3),(NULL,2,2),(1,3,3),(4,7,7)) t(k,a,b)");
}

TEST_F(NativeReadExecutionComparison, FragmentJobReadsRealRowGroupsExactlyOnce) {
    const auto file = root / "groups.parquet";
    write_input(file, "SELECT i AS k, (i % 3) AS v FROM range(5000) t(i)", true);
    auto table = pinned_file(file);
    const auto discovered = discover_parquet_table({file});
    table.file_statistics = discovered.file_statistics;
    table.file_row_groups = discovered.file_row_groups;
    const auto &groups = table.file_row_groups.at(file.string());
    ASSERT_GT(groups.size(), 1u);
    NativePlanningOptions options;
    options.source_partition_bytes = 1;
    const auto job = application->compile_fragment_job(projection(table), {{"t", table}}, 4, [] {}, false, options);
    const auto &tasks = job.stages.at(0).tasks;
    ASSERT_EQ(tasks.size(), groups.size());
    for (size_t i = 0; i < groups.size(); ++i) {
        ASSERT_EQ(tasks[i].inputs.size(), 1u);
        const auto &range = tasks[i].inputs.front().range;
        ASSERT_TRUE(range);
        EXPECT_EQ(range->begin, groups[i].row_start);
        EXPECT_EQ(range->end, groups[i].row_start + groups[i].rows);
    }
    const std::string rows = "SELECT i AS k, i % 3 AS a, i % 3 AS b FROM range(5000) t(i) WHERE i % 3 > 0";
    ASSERT_NO_FATAL_FAILURE(expect_local_delivery("bare-splits", static_cast<const ExecutionPlan &>(job), rows));
    expect_local_delivery("attached-splits", job, rows);
}

TEST_F(NativeReadExecutionComparison, FragmentJobCountsOnlySelectedOutputsAfterOneOfTwoTasksRetries) {
    auto table = pinned_file(input("intact", "(NULL,2),(1,3)"));
    table.files.push_back(input("lost", "(1,3),(4,7),(5,0)"));
    const auto job = fragment_job(table, true);
    const auto &markers = job.stages.at(0).native_fragment->metrics;
    ASSERT_EQ(markers.size(), 1u);
    auto metric = std::dynamic_pointer_cast<execution::metric::SQLMetric>(
        util::AccumulatorContext::get(markers.front().binding.accumulator));
    ASSERT_TRUE(metric);
    EXPECT_EQ(metric->value(), 0);
    std::multiset<std::string> files;
    for (const auto &file : table.files) files.insert("file://" + fs::absolute(file).lexically_normal().string());
    ASSERT_NO_FATAL_FAILURE(expect_result_recovery(job, files, QueryResultDelivery::LocalFile));
    EXPECT_EQ(metric->value(), 4);
}

TEST_F(NativeReadExecutionComparison, SameFragmentLossReplacesOnlyAttemptWithAndWithoutJob) {
    const auto compiled = fragment_job(pinned_file(input("single-loss", "(NULL,2),(1,3),(1,3),(4,0)")));
    ASSERT_NO_FATAL_FAILURE(recover_single_fragment("bare", compiled, false));
    ASSERT_NO_FATAL_FAILURE(recover_single_fragment("attached", compiled, true));
}

TEST_F(NativeReadExecutionComparison, FragmentRetryCountsOutputRowsOnceAcrossBothAttempts) {
    const auto compiled = fragment_job(pinned_file(input("counted", "(NULL,2),(1,3),(1,3),(4,0)")), true);
    const auto &stage = compiled.stages.at(0);
    const auto &markers = stage.native_fragment->metrics;
    ASSERT_EQ(markers.size(), 1u);
    const auto &binding = markers.front().binding;
    ASSERT_TRUE(compiled.validation && compiled.native_job);
    ASSERT_EQ(compiled.native_job->definition, compiled.validation);
    const auto base = validated_task_base(*compiled.native_job->definition, stage.id, 0);
    const auto snapshot = make_plan_snapshot_from_validation(compiled, "counted", compiled.validation);
    EXPECT_EQ(base, snapshot->task_base(stage.id, 0));
    const auto &bindings = base->computation()->metrics();
    ASSERT_EQ(bindings.size(), 1u);
    EXPECT_EQ(bindings.front().accumulator, binding.accumulator);
    EXPECT_EQ(bindings.front().definition.identity, binding.definition.identity);
    EXPECT_THROW(validated_task_base(*compiled.validation, stage.id, 1), std::out_of_range);
    auto metric = std::dynamic_pointer_cast<execution::metric::SQLMetric>(util::AccumulatorContext::get(binding.accumulator));
    ASSERT_TRUE(metric);
    EXPECT_EQ(metric->native_row_count_identity(), binding.definition.identity);
    EXPECT_EQ(metric->value(), 0);
    ASSERT_NO_FATAL_FAILURE(recover_single_fragment("counted", compiled, true));
    EXPECT_EQ(metric->value(), 3);
}

TEST_F(NativeReadExecutionComparison, MetricReceiptReadNeverGrantsPlanningFileAccess) {
    const auto job = fragment_job(pinned_file(input("source", "(1,7)")), true);
    const auto &binding = job.stages.at(0).native_fragment->metrics.at(0).binding;
    auto metric = std::dynamic_pointer_cast<execution::metric::SQLMetric>(
        util::AccumulatorContext::get(binding.accumulator));
    ASSERT_TRUE(metric);
    const auto &stage = job.stages.front();
    const auto &task = stage.tasks.front();
    const auto spec = plan_task_spec(job, stage, task, {"metric-reader", stage.id, task.id, 0}, root / "output");
    execute_task(spec);
    const auto result = read_result_manifest(spec.output_directory / "manifest.txt");
    validate_result_layout(spec, result);
    ASSERT_EQ(result.metrics.size(), 1u);
    const auto &path = result.metrics.front().path;
    duckdb::Connection planner(runtime->database());
    const auto denied = [&](const fs::path &file) {
        const auto scan = planner.Query("SELECT * FROM read_parquet(" + sql_string(file.string()) + ")");
        ASSERT_TRUE(scan->HasError());
        EXPECT_NE(scan->GetError().find("file system operations are disabled"), std::string::npos);
    };
    ASSERT_NO_FATAL_FAILURE(denied(path));
    const auto state = metric->read_native_row_count_state(path.string());
    ASSERT_TRUE(state);
    EXPECT_EQ(metric->prepare_native_row_counts(binding.definition.identity, {state}), std::vector<int64_t>{1});
    ASSERT_NO_FATAL_FAILURE(denied(path));

    // Duplicate the real aggregate state, retaining its native type proof.
    const auto invalid = root / "extra-row.parquet";
    const auto metadata = duckdb::Value::BLOB_RAW(native_boundary_metadata({state->data[0].GetType()})).ToSQLString();
    oracle->query("COPY (SELECT s.* FROM read_parquet(" + sql_string(path.string()) +
        ") s CROSS JOIN range(2)) TO " + sql_string(invalid.string()) + " (FORMAT PARQUET, KV_METADATA { '" +
        native_boundary_metadata_key + "': " + metadata + " })");
    try {
        metric->read_native_row_count_state(invalid.string());
        FAIL() << "accepted multiple state rows";
    } catch (const std::invalid_argument &error) {
        EXPECT_STREQ(error.what(), "metric state file must contain exactly one native row");
    }
    ASSERT_NO_FATAL_FAILURE(denied(invalid));
    EXPECT_EQ(metric->value(), 0);
    EXPECT_THROW(metric->read_native_row_count_state(root.string()), std::invalid_argument);
}

TEST_F(NativeReadExecutionComparison, RemoteRetentionRetryDoesNotCountProjectionRowsTwice) {
    counted_remote_projection(PublicationCase::RemoteRetry);
}

TEST_F(NativeReadExecutionComparison, CancelAfterSelectionKeepsCommittedCountWithoutPublishingRows) {
    counted_remote_projection(PublicationCase::CancelSelected);
}

TEST_F(NativeReadExecutionComparison, FragmentActionCancellationDoesNotConsumeNextAction) {
    const auto compiled = fragment_job(pinned_file(input("cancel", "(1,3)")));
    {
        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "cancel-worker");
        worker.start();
        test::RegisteredWorkers workers({worker.endpoint()});
        NetworkOptions options;
        options.aqe_enabled = false;
        NetworkCoordinator coordinator(root / "cancel-job", options, workers.scheduling(), workers.scheduler());
        ASSERT_TRUE(coordinator.request_cancel());
        EXPECT_THROW(execute(coordinator, compiled), Cancelled);
        EXPECT_TRUE(coordinator.attempts().empty());
        EXPECT_FALSE(fs::exists(root / "cancel-job" / "result.parquet"));
    }
    expect_local_delivery("after-cancel", compiled, "SELECT 1 k, 3 a, 3 b");
}

TEST_F(NativeReadExecutionComparison, FragmentActionRejectsForeignFactorySnapshotAndUnguardedRemoteDeliveryBeforeDispatch) {
    auto table = pinned_file(input("action", "(1,3)"));
    const auto compiled = fragment_job(table);
    const auto other = fragment_job(table);
    WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker");
    worker.start();
    test::RegisteredWorkers workers({worker.endpoint()});
    NetworkCoordinator coordinator(root / "job", NetworkOptions{}, workers.scheduling(), workers.scheduler());
    auto copy = compiled;
    copy.result_action_factory = other.result_action_factory;
    EXPECT_THROW(execute(coordinator, copy), std::invalid_argument);
    copy = compiled;
    ++copy.snapshots.front().snapshot_id;
    EXPECT_THROW(execute(coordinator, copy), std::invalid_argument);
    try {
        (void)execute(coordinator, compiled, QueryResultDelivery::RemotePartitions);
        FAIL() << "unguarded remote fragment execution";
    } catch (const std::invalid_argument &error) {
        EXPECT_STREQ(error.what(), "remote fragment Job requires a QueryService handoff");
    }
    EXPECT_TRUE(coordinator.attempts().empty());
    EXPECT_FALSE(fs::exists(root / "job" / "result.parquet"));
}

TEST_F(NativeReadExecutionComparison, GroupedJobPreservesNullGroupsCountsAndTotalsAcrossLayouts) {
    const std::string rows = "SELECT * FROM (VALUES (1,3,4),(2,1,NULL),(NULL,2,12)) t(k,n,total)";
    const auto single = pinned_file(input("all", "(1,2),(2,NULL),(NULL,5),(1,2),(1,NULL),(NULL,7)"));
    const auto standard = production(grouped(single), {{"t", single}});
    ASSERT_TRUE(standard.query.native_job);
    EXPECT_FALSE(standard.query.native_job->fragment);
    const auto local = application->compile_fragment_job(grouped(single), {{"t", single}}, 4, [] {});
    const StorageSchema schema{{1, "k", {StorageTypeId::BigInt}, true},
        {2, "n", {StorageTypeId::BigInt}, false}, {3, "total", {StorageTypeId::Decimal, 38, 0}, true}};
    EXPECT_EQ(result_schema(local), schema);
    ASSERT_NO_FATAL_FAILURE(expect_execution("complete", local, {}, rows, {}));
    auto split = pinned_file(input("left", "(1,2),(2,NULL),(NULL,5)"));
    split.files.push_back(input("right", "(1,2),(1,NULL),(NULL,7)"));
    const auto job = application->compile_fragment_job(grouped(split), {{"t", split}}, 4, [] {});
    EXPECT_EQ(result_schema(job), result_schema(local));
    ASSERT_NO_FATAL_FAILURE(expect_execution("grouped", job, {ExchangeKind::Hash}, rows, {}));
    auto empty = single;
    empty.files.clear();
    empty.empty_source = true;
    const auto zero = application->compile_fragment_job(grouped(empty), {{"t", empty}}, 4, [] {});
    EXPECT_EQ(result_schema(zero), result_schema(local));
    expect_execution("empty", zero, {}, "SELECT NULL::BIGINT k, 0::BIGINT n, NULL::DECIMAL(38,0) total WHERE FALSE", {});
}

TEST_F(NativeReadExecutionComparison, CancelAfterFragmentOutputInstallSealsResultSubmission) {
    interrupt_group_install(InstallStep::Outputs, true);
}

TEST_F(NativeReadExecutionComparison, FailureAfterFragmentOutputInstallSealsResultSubmission) {
    interrupt_group_install(InstallStep::Outputs, false);
}

TEST_F(NativeReadExecutionComparison, CancelAfterFragmentJobInstallWithholdsRevisionAndPublication) {
    interrupt_group_install(InstallStep::Job, true);
}

TEST_F(NativeReadExecutionComparison, FailureAfterFragmentJobInstallWithholdsRevisionAndPublication) {
    interrupt_group_install(InstallStep::Job, false);
}

TEST_F(NativeReadExecutionComparison, RevisedGroupKeepsSparseReaderIdsAndRejectsStaleInstallation) {
    auto table = pinned_file(input("first", "(1,2)"));
    table.files.push_back(input("second", "(1,3)"));
    NativePlanningOptions options;
    options.coalesce_fragment_result = true;
    const auto job = application->compile_fragment_job(grouped(table), {{"t", table}}, 4, [] {}, false, options);
    ASSERT_EQ(job.native_job->fragment->coalesce_result, job.result_stage);
    expect_writer_recovery(job, false);
}

TEST_F(NativeReadExecutionComparison, RevisedSharedJoinCountsBothReadsAndRepairsOneParent) {
    auto table = pinned_file(input("first", "(1,5)"));
    table.files.push_back(input("second", "(1,7)"));
    NativePlanningOptions options;
    options.coalesce_fragment_result = true;
    const auto job = application->compile_fragment_job(test::shared_join_query_fixture(table),
        {{"events", table}}, 4, [] {}, false, options);
    ASSERT_EQ(job.native_job->fragment->coalesce_result, job.result_stage);
    expect_writer_recovery(job, false);
}

TEST_F(NativeReadExecutionComparison, RevisedHashJoinFencesBothSelectionsAndPreservesUnequalMapDomains) {
    auto tables = pin_join(join_inputs());
    tables.at("customers").files.push_back(input("c3", "(2,10)"));
    NativePlanningOptions options;
    options.source_small_file_packing = false;
    options.coalesce_fragment_result = true;
    const auto job = application->compile_fragment_job(joined(tables), tables, 4, [] {}, false, options);
    ASSERT_EQ(job.native_job->fragment->coalesce_result, job.result_stage);
    ASSERT_EQ(job.stages.size(), 3u);
    ASSERT_EQ(job.stages.front().tasks.size(), 2u);
    ASSERT_EQ(job.stages[1].tasks.size(), 3u);
    expect_writer_recovery(job, false);
}

TEST_F(NativeReadExecutionComparison, GroupedJobRetainsMetricRolesAndRejectsLateMapLoss) {
    auto table = pinned_file(input("first", "(1,2)"));
    table.files.push_back(input("second", "(1,3)"));
    expect_writer_recovery(application->compile_fragment_job(grouped(table), {{"t", table}}, 4, [] {}), false);
}

TEST_F(NativeReadExecutionComparison, SharedJobPreservesAliasPairsAndOverlappingUnionGroups) {
    const auto single = pinned_file(input("whole", "(1,5),(2,4),(1,7),(NULL,5)"));
    auto split = pinned_file(input("first", "(1,5),(2,4)"));
    split.files.push_back(input("second", "(1,7),(NULL,5)"));
    for (const bool grouped : {false, true}) {
        const auto query = grouped ? test::grouped_union_query(single) : test::shared_join_query_fixture(single);
        const std::string rows = grouped ?
            "SELECT * FROM (VALUES (1,1),(1,2),(2,1),(NULL,1),(NULL,1)) t(k,n)" :
            "SELECT * FROM (VALUES (5,5),(5,7),(7,5),(7,7),(4,4)) t(a,b)";
        const auto local = application->compile_fragment_job(query, {{"events", single}}, 4, [] {});
        const auto job = application->compile_fragment_job(query, {{"events", split}}, 4, [] {});
        EXPECT_EQ(result_schema(local), result_schema(job));
        ASSERT_NO_FATAL_FAILURE(expect_execution(grouped ? "local-groups" : "local-aliases", local, {}, rows, {}));
        ASSERT_NO_FATAL_FAILURE(expect_execution(grouped ? "groups" : "aliases", job, {ExchangeKind::Hash}, rows, {}));
    }
}

TEST_F(NativeReadExecutionComparison, SharedJobRejectsMissingOrDuplicatedParentsBeforeRegistration) {
    auto table = pinned_file(input("first", "(1,5)"));
    table.files.push_back(input("second", "(1,7)"));
    for (const auto &query : {test::shared_join_query_fixture(table), test::grouped_union_query(table)}) {
        const auto plan = application->compile_fragment_job(query, {{"events", table}}, 4, [] {});
        const auto snapshot = make_plan_snapshot_from_validation(plan, "shared-binding", plan.validation);
        auto outputs = std::make_shared<StageOutputTracker>(snapshot, snapshot->query(), snapshot->sha256(), root);
        for (const bool duplicate : {false, true}) {
            auto copy = std::make_shared<NativeJobCompilation>(*plan.native_job);
            copy->make_result_observer = [](auto) -> std::unique_ptr<NativeResultActionObserver> {
                ADD_FAILURE() << "invalid parent reached the observer";
                return {};
            };
            auto &parents = copy->stages.back().parents;
            ASSERT_EQ(parents.size(), 1u);
            if (duplicate) parents.push_back(copy->stages.front().id);
            else parents.clear();
            EXPECT_THROW({ NativeJobExecution owner(copy, snapshot, outputs, AsyncLogFile{}); }, std::invalid_argument);
        }
    }
}

TEST_F(NativeReadExecutionComparison, GroupedJoinPreservesDuplicateContributionsAcrossExchanges) {
    auto tables = pin_join(join_inputs());
    tables.at("customers").files.push_back(input("c3", "(2,10)"));
    const auto customers = "SELECT * FROM (VALUES (1,24),(2,6)) t(customer,total)";
    const auto regions = "SELECT * FROM (VALUES (10,27),(20,3)) t(region,total)";
    const Exchanges hashes{ExchangeKind::Hash, ExchangeKind::Hash};
    auto rekey = hashes;
    rekey.insert(ExchangeKind::Hash);
    const Exchanges broadcast{ExchangeKind::Broadcast, ExchangeKind::Hash};
    ASSERT_NO_FATAL_FAILURE(expect_execution("fused", grouped_join_job(tables, GroupBy::Customer, JoinStrategy::Auto),
        hashes, customers, {}));
    ASSERT_NO_FATAL_FAILURE(expect_execution("fresh", grouped_join_job(tables, GroupBy::Customer,
        JoinStrategy::Shuffle, 4, false), rekey, customers, {}));
    ASSERT_NO_FATAL_FAILURE(expect_execution("region", grouped_join_job(tables, GroupBy::Region, JoinStrategy::Shuffle),
        rekey, regions, {}));
    ASSERT_NO_FATAL_FAILURE(expect_execution("probe", grouped_join_job(tables, GroupBy::Customer,
        JoinStrategy::BroadcastRight), broadcast, customers, {}));
    expect_execution("one-bucket", grouped_join_job(tables, GroupBy::Region, JoinStrategy::BroadcastRight, 1),
        broadcast, regions, {}, 1);
}

TEST_F(NativeReadExecutionComparison, GroupedJoinPreservesNullRegionAndAllNullSum) {
    auto tables = pin_join({{"orders", pinned_file(input("a", "(1,NULL),(2,3)"))},
        {"customers", pinned_file(input("b", "(1,NULL),(2,10)"))}});
    const auto local = grouped_join_job(tables, GroupBy::Region, JoinStrategy::Auto);
    ASSERT_NO_FATAL_FAILURE(expect_execution("local", local, {},
        "SELECT * FROM (VALUES (NULL,NULL),(10,3)) t(region,total)", {}));
    tables.at("orders").files.push_back(input("a2", "(1,NULL),(2,5)"));
    auto query = joined_group(tables, GroupBy::Region);
    auto &block = query.native_blocks.front();
    const LogicalType count{LogicalTypeId::BigInt};
    block.aggregates.push_back({"count_star", count, {}});
    test::query_outputs(query, {{"n", test::aggregate_reference(count, 2, false)}, {"region", block.groups[0]},
        {"total", test::aggregate_reference({LogicalTypeId::Decimal, 38, 0}, 1)}});
    const auto grouped = application->compile_fragment_job(query, tables, 4, [] {});
    expect_execution("regroup", grouped, {ExchangeKind::Hash, ExchangeKind::Hash, ExchangeKind::Hash},
        "SELECT * FROM (VALUES (2,NULL,NULL),(2,10,8)) t(n,region,total)", {});
}

TEST_F(NativeReadExecutionComparison, GroupedJoinFencesLateIntermediateCompletionAndInvalidation) {
    const auto tables = pin_join(join_inputs());
    ASSERT_NO_FATAL_FAILURE(expect_writer_recovery(grouped_join_job(tables, GroupBy::Region,
        JoinStrategy::Shuffle), false));
    expect_writer_recovery(grouped_join_job(tables, GroupBy::Region, JoinStrategy::BroadcastRight), false);
}

TEST_F(NativeReadExecutionComparison, GroupedJoinRejectsFlattenedOrRewiredDependenciesBeforeObservation) {
    const auto tables = pin_join(join_inputs());
    for (auto strategy : {JoinStrategy::Shuffle, JoinStrategy::BroadcastRight}) {
        const auto compiled = grouped_join_job(tables, GroupBy::Region, strategy);
        const auto snapshot = make_plan_snapshot_from_validation(compiled, "group-parents", compiled.validation);
        auto outputs = std::make_shared<StageOutputTracker>(snapshot, snapshot->query(), snapshot->sha256(), root);
        size_t observers = 0;
        const auto reject = [&](auto change) {
            auto job = std::make_shared<NativeJobCompilation>(*compiled.native_job);
            job->make_result_observer = [&](auto) -> std::unique_ptr<NativeResultActionObserver> {
                ++observers;
                return {};
            };
            auto &middle = job->stages.at(job->stages.size() - 2);
            change(job->stages.front(), middle, job->stages.back());
            EXPECT_THROW({ NativeJobExecution owner(job, snapshot, outputs, AsyncLogFile{}); }, std::invalid_argument);
        };
        reject([](auto &, auto &join, auto &result) { result.parents = join.parents; });
        reject([](auto &, auto &join, auto &) { join.parents.clear(); });
        reject([](auto &, auto &join, auto &result) { join.parents[0] = result.id; });
        reject([](auto &scan, auto &, auto &result) { result.parents.push_back(scan.id); });
        reject([](auto &scan, auto &join, auto &) { std::swap(scan.provenance, join.provenance); });
        EXPECT_EQ(observers, 0u);
        outputs->retire();
        outputs->release();
    }
}

TEST_F(NativeReadExecutionComparison, JoinJobRecollectsBuildWithoutAcceptingAnOldRoundOrReplacingResult) {
    expect_writer_recovery(join_job(pin_join(join_inputs()), JoinStrategy::BroadcastRight), true);
}

TEST_F(NativeReadExecutionComparison, JoinJobPreservesDuplicatePairsAndRejectsNullMatches) {
    const auto tables = pin_join(join_inputs());
    const auto rows = "SELECT * FROM (VALUES (5,10),(5,10),(7,10),(7,10),(3,20)) t(amount,region)";
    const Exchanges hashes{ExchangeKind::Hash, ExchangeKind::Hash};
    ASSERT_NO_FATAL_FAILURE(expect_execution("hash", join_job(tables, JoinStrategy::Auto), hashes, rows, {}));
    ASSERT_NO_FATAL_FAILURE(expect_execution("one", join_job(tables, JoinStrategy::Shuffle, 1), hashes, rows, {}, 1));
    ASSERT_NO_FATAL_FAILURE(expect_execution("broadcast", join_job(tables, JoinStrategy::BroadcastRight),
        {ExchangeKind::Broadcast}, rows, {}));
    auto local = tables;
    for (auto &entry : local) entry.second.files.resize(1);
    expect_execution("local", join_job(local, JoinStrategy::Auto), {},
        "SELECT * FROM (VALUES (5,10),(3,20)) t(amount,region)", {});
}

TEST_F(NativeReadExecutionComparison, JoinJobKeepsEitherTypedEmptyInputAcrossBothStrategies) {
    auto tables = pin_join(join_inputs());
    auto &build = tables.at("customers");
    auto build_files = std::move(build.files);
    build.files.clear();
    build.empty_source = true;
    const auto rows = "SELECT NULL::BIGINT amount, NULL::BIGINT region WHERE FALSE";
    ASSERT_NO_FATAL_FAILURE(expect_execution("hash", join_job(tables, JoinStrategy::Shuffle),
        {ExchangeKind::Hash, ExchangeKind::Hash}, rows, {}));
    ASSERT_NO_FATAL_FAILURE(expect_execution("broadcast", join_job(tables, JoinStrategy::BroadcastRight),
        {ExchangeKind::Broadcast}, rows, {}));
    auto &probe = tables.at("orders");
    build.files = std::move(build_files);
    build.empty_source = false;
    probe.files.clear();
    probe.empty_source = true;
    ASSERT_NO_FATAL_FAILURE(expect_execution("hash-empty-probe", join_job(tables, JoinStrategy::Shuffle),
        {ExchangeKind::Hash, ExchangeKind::Hash}, rows, {}));
    expect_execution("empty-probe", join_job(tables, JoinStrategy::BroadcastRight), {ExchangeKind::Broadcast}, rows, {});
}

TEST_F(NativeReadExecutionComparison, JoinJobRejectsMissingDuplicateAndForeignParentsBeforeObservation) {
    const auto tables = pin_join(join_inputs());
    for (const auto strategy : {JoinStrategy::Shuffle, JoinStrategy::BroadcastRight}) {
        const auto compiled = join_job(tables, strategy);
        const auto other = join_job(tables, strategy);
        const auto snapshot = make_plan_snapshot_from_validation(compiled, "parents", compiled.validation);
        auto outputs = std::make_shared<StageOutputTracker>(snapshot, snapshot->query(), snapshot->sha256(), root);
        size_t observers = 0;
        const auto reject = [&](auto change) {
            auto job = std::make_shared<NativeJobCompilation>(*compiled.native_job);
            job->make_result_observer = [&](auto) -> std::unique_ptr<NativeResultActionObserver> {
                ++observers;
                return {};
            };
            change(job->stages);
            EXPECT_THROW({ NativeJobExecution owner(job, snapshot, outputs, AsyncLogFile{}); }, std::invalid_argument);
        };
        reject([](auto &stages) { stages.back().parents.pop_back(); });
        reject([](auto &stages) { stages[0].broadcast = !stages[0].broadcast; });
        reject([&](auto &stages) { stages[0].provenance = other.native_job->stages[0].provenance; });
        if (strategy == JoinStrategy::Shuffle) {
            reject([](auto &stages) { stages.back().parents[1] = stages.back().parents[0]; });
            reject([](auto &stages) { stages[1].shuffle_id = stages[0].shuffle_id; });
            reject([](auto &stages) { std::swap(stages[0].provenance, stages[1].provenance); });
        }
        EXPECT_EQ(observers, 0u);
        outputs->retire();
        outputs->release();
    }
}

TEST_F(NativeReadExecutionComparison, GroupedJobRejectsForeignWriterOrChangedEdgeBeforeObservation) {
    auto table = pinned_file(input("left", "(1,2)"));
    table.files.push_back(input("right", "(1,3)"));
    const auto compile = [&] { return application->compile_fragment_job(grouped(table), {{"t", table}}, 4, [] {}); };
    const auto compiled = compile();
    const auto other = compile();
    ASSERT_EQ(compiled.native_job->stages.size(), 2u);
    ASSERT_NE(compiled.native_job->stages.front().shuffle_id, other.native_job->stages.front().shuffle_id);
    const auto snapshot = make_plan_snapshot_from_validation(compiled, "binding", compiled.validation);
    auto outputs = std::make_shared<StageOutputTracker>(snapshot, snapshot->query(), snapshot->sha256(), root);
    size_t observers = 0;
    const auto rejected = [&](auto change) {
        auto copy = std::make_shared<NativeJobCompilation>(*compiled.native_job);
        copy->make_result_observer = [&](auto) -> std::unique_ptr<NativeResultActionObserver> {
            ++observers;
            return {};
        };
        change(*copy);
        EXPECT_THROW({ NativeJobExecution owner(copy, snapshot, outputs, AsyncLogFile{}); }, std::invalid_argument);
    };
    rejected([&](auto &job) { job.stages.front().provenance = other.native_job->stages.front().provenance; });
    rejected([&](auto &job) { job.stages.front().shuffle_id = other.native_job->stages.front().shuffle_id; });
    rejected([](auto &job) { std::swap(job.stages.front().provenance, job.stages.back().provenance); });
    rejected([](auto &job) { ++job.stages.front().output_port; });
    rejected([](auto &job) { ++*job.stages.front().exchange; });
    rejected([](auto &job) { job.stages.back().parents.clear(); });
    rejected([](auto &job) { job.stages.pop_back(); });
    EXPECT_EQ(observers, 0u);
    outputs->retire();
    outputs->release();
}

TEST_F(NativeReadExecutionComparison, FragmentAdmissionRejectsChangedOriginPortAndMissingMetricsBeforeObservation) {
    const auto table = pinned_file(input("binding", "(1,3)"));
    const auto compiled = fragment_job(table, true);
    const auto other = fragment_job(table);
    const auto snapshot = make_plan_snapshot_from_validation(compiled, "binding", compiled.validation);
    auto outputs = std::make_shared<StageOutputTracker>(snapshot, snapshot->query(), snapshot->sha256(), root);
    size_t observers = 0;
    const auto rejected = [&](auto change, const char *reason) {
        auto copy = std::make_shared<NativeJobCompilation>(*compiled.native_job);
        copy->make_result_observer = [&](auto) -> std::unique_ptr<NativeResultActionObserver> {
            ++observers;
            throw std::logic_error("observer started before validating fragment Job");
        };
        change(*copy);
        try {
            NativeJobExecution owner(copy, snapshot, outputs, AsyncLogFile{});
            owner.close({});
            FAIL() << "admitted foreign fragment Job";
        } catch (const std::invalid_argument &error) {
            EXPECT_NE(std::string(error.what()).find(reason), std::string::npos) << error.what();
        }
    };
    rejected([&](auto &job) { job.stages.front().provenance = other.native_job->stages.front().provenance; },
        "changed source or target");
    rejected([](auto &job) { ++job.stages.front().output_port; }, "changed source or target");
    rejected([](auto &job) { job.fragment.reset(); }, "source kind differs");
    rejected([](auto &job) { job.make_metrics_completion = {}; }, "original single Result binding");
    EXPECT_EQ(observers, 0u);
    EXPECT_EQ(outputs->selected_count(compiled.stages.front()), 0u);
    outputs->retire();
    outputs->release();
}

TEST_F(NativeReadExecutionComparison, NativeActionSuccessCommitsReadOnlyAfterWorkerDrain) {
    compare_action_completion(ActionOutcome::Success);
}

TEST_F(NativeReadExecutionComparison, DisabledColumnPruningReusesScopedReadForStandardJob) {
    fragment_service_read(PublicationCase::CancelPublished, QueryResultDelivery::LocalFile, true);
}

TEST_F(NativeReadExecutionComparison, CancelOptimizedEmptyFragmentReleasesReadWithoutDispatch) {
    expect_before_dispatch(BeforeDispatch::CancelOptimizedEmpty);
}

TEST_F(NativeReadExecutionComparison, DeniedFragmentJobNeverAcquiresReadOrDispatches) {
    expect_before_dispatch(BeforeDispatch::DeniedFragmentJob);
}

TEST_F(NativeReadExecutionComparison, FragmentJobPublishedFileRejectsCancellationAndCommitsAfterWorkerDrain) {
    fragment_service_read(PublicationCase::CancelPublished);
}

TEST_F(NativeReadExecutionComparison, FragmentJobCancellationAfterSelectionAbortsAfterWorkerDrain) {
    fragment_service_read(PublicationCase::CancelSelected);
}

TEST_F(NativeReadExecutionComparison, FragmentJobDeliveryFailureWithholdsCursorAndAbortsAfterWorkerDrain) {
    fragment_service_read(PublicationCase::FailAfterDelivery);
}

TEST_F(NativeReadExecutionComparison, SharedAliasesRepairOneMapBeforePublishingRemotePairs) {
    exchange_service_read(ExchangeCase::RepairMap, ReadGraph::SharedJoin);
}

TEST_F(NativeReadExecutionComparison, CoalescedSharedJoinPublishesAllLocalAliasPairs) {
    exchange_service_read(ExchangeCase::Local, ReadGraph::SharedJoin, ResultRead::Merge);
}

TEST_F(NativeReadExecutionComparison, CoalescedSharedJoinRepairsOneMapBeforeBothAliasesReadAgain) {
    exchange_service_read(ExchangeCase::RepairMap, ReadGraph::SharedJoin, ResultRead::Merge);
}

TEST_F(NativeReadExecutionComparison, SharedGroupsRepairOneMapBeforeRegisteringUnionResult) {
    exchange_service_read(ExchangeCase::RepairMap, ReadGraph::SharedGroups);
}

TEST_F(NativeReadExecutionComparison, CancelSharedMapBeforeEitherGroupPublishes) {
    exchange_service_read(ExchangeCase::CancelMap, ReadGraph::SharedGroups);
}

TEST_F(NativeReadExecutionComparison, ScopedGroupedJoinRepairsIntermediateWithoutRescanningEitherInput) {
    exchange_service_read(ExchangeCase::RepairMap, ReadGraph::HashRegion);
}

TEST_F(NativeReadExecutionComparison, ScopedGroupedBroadcastRepairsIntermediateWithoutRecollectingBuild) {
    exchange_service_read(ExchangeCase::RepairMap, ReadGraph::BroadcastRegion);
}

TEST_F(NativeReadExecutionComparison, ScopedGroupedJoinCancelsBeforeOpeningFinalGroup) {
    exchange_service_read(ExchangeCase::CancelMap, ReadGraph::HashRegion);
}

TEST_F(NativeReadExecutionComparison, ScopedGroupedBroadcastClosesBothReadsOnFailedDelivery) {
    exchange_service_read(ExchangeCase::FailDelivery, ReadGraph::BroadcastRegion);
}

TEST_F(NativeReadExecutionComparison, ScopedHashJoinRepairsOnlyLostLeftMap) {
    exchange_service_read(ExchangeCase::RepairMap, ReadGraph::HashLeft);
}

TEST_F(NativeReadExecutionComparison, ScopedHashJoinRepairsOnlyLostRightMap) {
    exchange_service_read(ExchangeCase::RepairMap, ReadGraph::HashRight);
}

TEST_F(NativeReadExecutionComparison, CoalescedHashJoinRepairsOnlyLostLeftMap) {
    exchange_service_read(ExchangeCase::RepairMap, ReadGraph::HashLeft, ResultRead::Merge);
}

TEST_F(NativeReadExecutionComparison, CoalescedHashJoinRepairsOnlyLostRightMap) {
    exchange_service_read(ExchangeCase::RepairMap, ReadGraph::HashRight, ResultRead::Merge);
}

TEST_F(NativeReadExecutionComparison, CoalescedHashJoinPublishesOneTypedEmptyResult) {
    exchange_service_read(ExchangeCase::RemoteEmpty, ReadGraph::HashRight, ResultRead::Merge);
}

TEST_F(NativeReadExecutionComparison, CoalescedHashJoinAbortsBothReadsOnDeliveryFailure) {
    exchange_service_read(ExchangeCase::FailDelivery, ReadGraph::HashLeft, ResultRead::Merge);
}

TEST_F(NativeReadExecutionComparison, HashJoinKeepsBothLayoutsWhenCoalescingIsDisabled) {
    exchange_service_read(ExchangeCase::Local, ReadGraph::HashLeft, ResultRead::DisableCoalesce);
}

TEST_F(NativeReadExecutionComparison, ScopedHashJoinCancelsBeforeResultRegistration) {
    exchange_service_read(ExchangeCase::CancelMap, ReadGraph::HashLeft);
}

TEST_F(NativeReadExecutionComparison, ScopedBroadcastJoinPublishesOnlyProbeOutputs) {
    exchange_service_read(ExchangeCase::Local, ReadGraph::Broadcast);
}

TEST_F(NativeReadExecutionComparison, ScopedBroadcastJoinRecollectsAfterBuildLoss) {
    exchange_service_read(ExchangeCase::RepairMap, ReadGraph::Broadcast);
}

TEST_F(NativeReadExecutionComparison, ScopedBroadcastJoinPublishesOneTypedEmptyProbe) {
    exchange_service_read(ExchangeCase::RemoteEmpty, ReadGraph::Broadcast);
}

TEST_F(NativeReadExecutionComparison, ScopedBroadcastJoinCancelsAfterCollection) {
    exchange_service_read(ExchangeCase::CancelMap, ReadGraph::Broadcast);
}

TEST_F(NativeReadExecutionComparison, ScopedHashJoinAbortsBothReadsOnDeliveryFailure) {
    exchange_service_read(ExchangeCase::FailDelivery, ReadGraph::HashRight);
}

TEST_F(NativeReadExecutionComparison, GroupedReadPublishesOneLocalCursorAfterBothStages) {
    exchange_service_read(ExchangeCase::Local);
}

TEST_F(NativeReadExecutionComparison, SparseGroupDeliversTasksZeroAndTwoAfterMapRepair) {
    exchange_service_read(ExchangeCase::RepairMap, ReadGraph::Group, ResultRead::Sparse);
}

TEST_F(NativeReadExecutionComparison, SparseGroupDeliveryFailureReleasesBothRemoteFiles) {
    exchange_service_read(ExchangeCase::FailDelivery, ReadGraph::Group, ResultRead::Sparse);
}

TEST_F(NativeReadExecutionComparison, CancelBeforeGroupCoalescingPreventsResultRegistration) {
    exchange_service_read(ExchangeCase::CancelMap, ReadGraph::Group, ResultRead::Merge);
}

TEST_F(NativeReadExecutionComparison, CoalescedGroupPublishesOneLocalResultFromFourBuckets) {
    exchange_service_read(ExchangeCase::Local, ReadGraph::Group, ResultRead::Merge);
}

TEST_F(NativeReadExecutionComparison, CoalescedGroupRepairsOneMapAndPublishesOnlyTheNewRemoteAttempt) {
    exchange_service_read(ExchangeCase::RepairMap, ReadGraph::Group, ResultRead::Merge);
}

TEST_F(NativeReadExecutionComparison, CoalescedEmptyGroupRetainsOneTypedRemoteFile) {
    exchange_service_read(ExchangeCase::RemoteEmpty, ReadGraph::Group, ResultRead::Merge);
}

TEST_F(NativeReadExecutionComparison, CoalescedGroupDeliveryFailureWithholdsCursorAndReleasesLease) {
    exchange_service_read(ExchangeCase::FailDelivery, ReadGraph::Group, ResultRead::Merge);
}

TEST_F(NativeReadExecutionComparison, GroupReadKeepsAllBucketsWhenAQEIsDisabled) {
    exchange_service_read(ExchangeCase::Local, ReadGraph::Group, ResultRead::DisableAQE);
}

TEST_F(NativeReadExecutionComparison, GroupReadKeepsAllBucketsWhenCoalescingIsDisabled) {
    exchange_service_read(ExchangeCase::Local, ReadGraph::Group, ResultRead::DisableCoalesce);
}

TEST_F(NativeReadExecutionComparison, GroupedRemoteReadRepairsOnlyTheLostMapAndPublishesResultBucketsOnce) {
    exchange_service_read(ExchangeCase::RepairMap);
}

TEST_F(NativeReadExecutionComparison, GroupedRemoteReadRetainsOneTypedFileForFourEmptyBuckets) {
    exchange_service_read(ExchangeCase::RemoteEmpty);
}

TEST_F(NativeReadExecutionComparison, GroupedReadCancellationAtMapCompletionAbortsAfterDrain) {
    exchange_service_read(ExchangeCase::CancelMap);
}

TEST_F(NativeReadExecutionComparison, GroupedRemoteDeliveryFailureWithholdsCursorAndReleasesFiles) {
    exchange_service_read(ExchangeCase::FailDelivery);
}

TEST_F(NativeReadExecutionComparison, RemoteFragmentJobSkipsEmptyFirstTaskButNotItsReceipt) {
    remote_split_delivery(PublicationCase::RemoteRows);
}

TEST_F(NativeReadExecutionComparison, RemoteFragmentJobKeepsOneTypedFileAcrossEmptyTasks) {
    remote_split_delivery(PublicationCase::RemoteFiltered);
}

TEST_F(NativeReadExecutionComparison, RemoteFragmentJobRepairsOnlyTheMissingSecondTask) {
    remote_split_delivery(PublicationCase::RemoteRetry);
}

TEST_F(NativeReadExecutionComparison, RemoteFragmentJobRejectsLateCancellationAndReleasesAfterConsumption) {
    fragment_service_read(PublicationCase::RemoteRows, QueryResultDelivery::RemotePartitions);
}

TEST_F(NativeReadExecutionComparison, RemoteFragmentJobRetainsOneTypedFileWhenAllRowsAreFiltered) {
    fragment_service_read(PublicationCase::RemoteFiltered, QueryResultDelivery::RemotePartitions);
}

TEST_F(NativeReadExecutionComparison, RemoteFragmentJobCancellationBeforeRetentionLeavesNoLease) {
    fragment_service_read(PublicationCase::CancelSelected, QueryResultDelivery::RemotePartitions);
}

TEST_F(NativeReadExecutionComparison, RemoteFragmentJobPublishesOnlyReplacementAfterRetentionLoss) {
    fragment_service_read(PublicationCase::RemoteRetry, QueryResultDelivery::RemotePartitions);
}

TEST_F(NativeReadExecutionComparison, RemoteFragmentJobActionFailureReleasesBeforeClientRelease) {
    fragment_service_read(PublicationCase::FailAfterDelivery, QueryResultDelivery::RemotePartitions);
}

TEST_F(NativeReadExecutionComparison, LastNativeCallbackFailureWithholdsCursorAndAbortsReadAfterWorkerDrain) {
    compare_action_completion(ActionOutcome::CallbackFailure);
}

TEST_F(NativeReadExecutionComparison, RemoteNativeActionTransfersLeaseToServiceBeforeReadCommit) {
    compare_action_completion(ActionOutcome::Success, QueryResultDelivery::RemotePartitions);
}

TEST_F(NativeReadExecutionComparison, RemoteNativeCallbackFailureReleasesLeaseBeforeClientRelease) {
    compare_action_completion(ActionOutcome::CallbackFailure, QueryResultDelivery::RemotePartitions);
}

TEST_F(NativeReadExecutionComparison, RemoteRegistrationFailureReleasesDeliveredLeaseBeforeClientRelease) {
    compare_action_completion(ActionOutcome::RegistrationFailure, QueryResultDelivery::RemotePartitions);
}

TEST_F(NativeReadExecutionComparison, NativeJobListenerFailureKeepsNextReceiptAndPublishedFile) {
    struct Listener final : scheduler::JobListener {
        std::exception_ptr injected = std::make_exception_ptr(std::runtime_error("first partition listener failed"));
        std::vector<std::string> events;
        std::vector<NativeResultPartitionReceipt> receipts;
        std::vector<std::exception_ptr> errors;
        std::optional<NativeResultActionPublication> publication;

        void task_succeeded(int32_t index, const std::any &value) override {
            events.push_back("output-" + std::to_string(index));
            receipts.push_back(std::any_cast<const NativeResultPartitionReceipt &>(value));
            if (!index) std::rethrow_exception(injected);
        }
        void job_failed(std::exception_ptr error) override {
            events.emplace_back("listener-error");
            errors.push_back(error);
        }
    };
    struct ActionObserver final : NativeResultActionObserver {
        std::shared_ptr<Listener> listener;
        explicit ActionObserver(std::shared_ptr<Listener> value) : listener(std::move(value)) {}
        void finished(std::optional<NativeResultActionPublication> publication, std::exception_ptr error) override {
            listener->events.emplace_back("finished");
            listener->publication = std::move(publication);
            listener->errors.push_back(error);
        }
    };

    const TableDefinition table({input("first", "(1,3)"), input("second", "(NULL,2)")}, fields);
    NativePlanningOptions options;
    options.source_small_file_packing = false;
    auto plan = production(projection(table), {{"t", table}}, JoinStrategy::Auto, {}, options).query;
    ASSERT_EQ(plan.stages.size(), 1u);
    const auto &stage = plan.stages.front();
    ASSERT_EQ(stage.tasks.size(), 2u);
    ASSERT_TRUE(plan.native_job);
    // The production Result action is bound to the original compilation identity.
    // Exercise the Coordinator's Job API independently with a test-only attachment.
    auto job = std::make_shared<NativeJobCompilation>(*plan.native_job);
    ASSERT_FALSE(job->make_listener || job->action_failed || job->make_result_observer);
    const auto listener = std::make_shared<Listener>();
    job->make_listener = [listener] { return listener; };
    job->action_failed = [listener](std::exception_ptr error) {
        listener->events.emplace_back("action-error");
        listener->errors.push_back(error);
    };
    job->make_result_observer = [listener](auto) { return std::make_unique<ActionObserver>(listener); };
    plan.result_action_factory.reset();
    plan.native_job = std::move(job);

    WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker");
    worker.start();
    test::RegisteredWorkers workers({worker.endpoint()});
    NetworkOptions network;
    network.aqe_enabled = false;
    NetworkCoordinator coordinator(root / "job", network, workers.scheduling(), workers.scheduler());
    const auto delivered = coordinator.execute_result(plan, QueryResultDelivery::LocalFile);
    EXPECT_FALSE(coordinator.request_cancel());
    const std::vector<std::string> events{"output-0", "action-error", "listener-error", "output-1", "finished"};
    EXPECT_EQ(listener->events, events);
    ASSERT_EQ(listener->errors.size(), 3u);
    for (const auto &error : listener->errors) EXPECT_EQ(error, listener->injected);
    ASSERT_TRUE(listener->publication);
    const auto &publication = *listener->publication;
    ASSERT_TRUE(publication.definition);
    EXPECT_EQ(publication.definition->query(), coordinator.query_id());
    EXPECT_EQ(publication.definition->sha256(), fingerprint_bytes(encode_plan(plan, coordinator.query_id())).sha256);
    EXPECT_EQ(publication.stage_round, 1u);
    EXPECT_FALSE(publication.remote);
    EXPECT_EQ(publication.publication.bytes, delivered.bytes);
    EXPECT_EQ(publication.publication.sha256, delivered.sha256);
    ASSERT_EQ(listener->receipts.size(), 2u);
    ASSERT_EQ(coordinator.attempts().size(), 2u);
    for (size_t i = 0; i < listener->receipts.size(); ++i) {
        const auto &receipt = listener->receipts[i];
        ASSERT_TRUE(receipt.selected);
        EXPECT_EQ(receipt.output_id, i);
        EXPECT_EQ(receipt.definition, publication.definition);
        EXPECT_EQ(receipt.stage_round, publication.stage_round);
        EXPECT_FALSE(receipt.remote);
        EXPECT_EQ(receipt.publication.sha256, delivered.sha256);
        const TaskIdentity selected{coordinator.query_id(), stage.id, stage.tasks[i].id, 0};
        EXPECT_EQ(receipt.selected->identity, selected);
    }
    expect_local_file(delivered, "SELECT * FROM (VALUES (NULL,2,2),(1,3,3)) t(k,a,b)");
}

TEST_F(NativeReadExecutionComparison, ProductionCancelAfterSelectionPreventsPublication) {
    compare_publication(true, PublicationCase::CancelSelected);
}

TEST_F(NativeReadExecutionComparison, FragmentCancelAfterSelectionPreventsPublication) {
    compare_publication(false, PublicationCase::CancelSelected);
}

TEST_F(NativeReadExecutionComparison, ProductionCancelAfterFileCommitPreservesResult) {
    compare_publication(true, PublicationCase::CancelPublished);
}

TEST_F(NativeReadExecutionComparison, FragmentCancelAfterFileCommitPreservesResult) {
    compare_publication(false, PublicationCase::CancelPublished);
}

TEST_F(NativeReadExecutionComparison, ProductionThrowingServiceCallbackPreservesResultAndNextQuery) {
    compare_publication(true, PublicationCase::ThrowOnSuccess);
}

TEST_F(NativeReadExecutionComparison, FragmentThrowingServiceCallbackPreservesResultAndNextQuery) {
    compare_publication(false, PublicationCase::ThrowOnSuccess);
}

TEST_F(NativeReadExecutionComparison, ProductionRemoteCursorReadsAndReleasesSelectedFile) {
    compare_publication(true, PublicationCase::RemoteRows);
}

TEST_F(NativeReadExecutionComparison, FragmentRemoteCursorReadsAndReleasesSelectedFile) {
    compare_publication(false, PublicationCase::RemoteRows);
}

TEST_F(NativeReadExecutionComparison, ProductionRemoteCursorRetainsTypedFilteredOutput) {
    compare_publication(true, PublicationCase::RemoteFiltered);
}

TEST_F(NativeReadExecutionComparison, FragmentRemoteCursorRetainsTypedFilteredOutput) {
    compare_publication(false, PublicationCase::RemoteFiltered);
}

TEST_F(NativeReadExecutionComparison, ProductionJobPublishesOnlyRepairedSelectionAfterResultLoss) {
    recover_projection(true);
}

TEST_F(NativeReadExecutionComparison, FragmentDagRecomputesOnlyMissingResultWithoutJob) {
    recover_projection(false);
}

TEST_F(NativeReadExecutionComparison, ProductionRemoteResultRetriesOnlyLostSelectionAndReleasesFinalLeases) {
    recover_projection(true, QueryResultDelivery::RemotePartitions);
}

TEST_F(NativeReadExecutionComparison, FragmentRemoteResultRetriesOnlyLostSelectionAndReleasesFinalLeases) {
    recover_projection(false, QueryResultDelivery::RemotePartitions);
}

TEST_F(NativeReadExecutionComparison, MismatchedSnapshotAbortsAcquisitionBeforeDispatch) {
    expect_before_dispatch(BeforeDispatch::StaleSnapshot);
}

TEST_F(NativeReadExecutionComparison, CancelBeforeDispatchReleasesCompiledProductionRead) {
    expect_before_dispatch(BeforeDispatch::CancelProduction);
}

TEST_F(NativeReadExecutionComparison, CancelBeforeDispatchReleasesCompiledFragmentRead) {
    expect_before_dispatch(BeforeDispatch::CancelFragment);
}

TEST_F(NativeReadExecutionComparison, FragmentJobStaleReadAbortsBeforeDispatch) {
    expect_before_dispatch(BeforeDispatch::StaleFragmentJob);
}

TEST_F(NativeReadExecutionComparison, CancelBeforeDispatchReleasesCompiledFragmentJob) {
    expect_before_dispatch(BeforeDispatch::CancelFragmentJob);
}

TEST_F(NativeReadExecutionComparison, SingleTaskLocalDeliveryPreservesAliasesAndDuplicates) {
    compare_local_delivery("(NULL,2),(1,3),(1,3),(2,0),(3,NULL)",
        "SELECT * FROM (VALUES (NULL,2,2),(1,3,3),(1,3,3)) t(k,a,b)");
}

TEST_F(NativeReadExecutionComparison, SingleTaskLocalDeliveryKeepsSchemaAfterFilteringAllRows) {
    compare_local_delivery("(1,NULL),(2,0),(NULL,-1)",
        "SELECT NULL::BIGINT k, NULL::BIGINT a, NULL::BIGINT b WHERE FALSE");
}

TEST_F(NativeReadExecutionComparison, FilteredProjectionPreservesNullAndCrossFileDuplicates) {
    const TableDefinition table({input("first", "(NULL,2),(1,3)"), input("second", "(1,3),(2,0),(3,NULL)")}, fields);
    compare_results(projection(table), {{"t", table}}, {},
        "SELECT * FROM (VALUES (NULL,2,2),(1,3,3),(1,3,3)) t(k,a,b)");
}

TEST_F(NativeReadExecutionComparison, FilterRejectsEveryRowAcrossBothFiles) {
    const TableDefinition table({input("first", "(1,NULL),(2,0)"), input("second", "(NULL,-1)")}, fields);
    compare_results(projection(table), {{"t", table}}, {},
        "SELECT NULL::BIGINT k, NULL::BIGINT a, NULL::BIGINT b WHERE FALSE");
}

TEST_F(NativeReadExecutionComparison, HashGroupingCombinesNullKeysAndKeepsAllNullSums) {
    const TableDefinition table({input("first", "(1,2),(2,NULL),(NULL,5)"),
        input("second", "(1,2),(1,NULL),(2,NULL),(NULL,7)")}, fields);
    auto query = test::scan_query_fixture("t", table);
    const auto key = test::query_column(query, 1, "k");
    const auto value = test::query_column(query, 1, "v");
    const LogicalType count{LogicalTypeId::BigInt};
    const LogicalType total{LogicalTypeId::Decimal, 38, 0};
    auto &block = query.native_blocks.front();
    block.aggregation = true;
    block.groups = {key};
    block.aggregates = {{"count_star", count, {}, false, {}}, {"count", count, {value}, false, {}},
        {"sum", total, {value}, false, {}}};
    test::query_outputs(query, {{"k", key}, {"n", test::aggregate_reference(count, 1, false)},
        {"non_null_count", test::aggregate_reference(count, 2, false)},
        {"total", test::aggregate_reference(total, 3)}});
    compare_results(query, {{"t", table}}, {ExchangeKind::Hash},
        "SELECT * FROM (VALUES (1,3,2,4),(2,2,0,NULL),(NULL,2,2,12)) t(k,n,non_null_count,total)");
}

TEST_F(NativeReadExecutionComparison, ShuffledJoinPreservesManyToManyMatches) {
    compare_join(JoinStrategy::Shuffle, {ExchangeKind::Hash, ExchangeKind::Hash}, JoinRead::Fixed);
}

TEST_F(NativeReadExecutionComparison, AdaptiveJoinKeepsFourReadersWhenCoalescingIsDisabled) {
    compare_join(JoinStrategy::Shuffle, {ExchangeKind::Hash, ExchangeKind::Hash}, JoinRead::AdaptiveUnmerged);
}

TEST_F(NativeReadExecutionComparison, AdaptiveJoinCoalescesBothSidesIntoOneCompleteRead) {
    compare_join(JoinStrategy::Shuffle, {ExchangeKind::Hash, ExchangeKind::Hash}, JoinRead::Coalesced);
}

TEST_F(NativeReadExecutionComparison, BroadcastJoinReadsTheEntireRightSide) {
    compare_join(JoinStrategy::BroadcastRight, {ExchangeKind::Broadcast});
}

TEST_F(NativeReadExecutionComparison, CustomerTotalsReuseBothJoinInputsWithoutAnotherShuffle) {
    compare_grouped_join(GroupBy::Customer, {ExchangeKind::Hash, ExchangeKind::Hash},
        "SELECT * FROM (VALUES (1,24),(2,6)) t(customer,total)");
}

TEST_F(NativeReadExecutionComparison, RegionTotalsRepartitionJoinedOrdersBeforeGrouping) {
    compare_grouped_join(GroupBy::Region, {ExchangeKind::Hash, ExchangeKind::Hash, ExchangeKind::Hash},
        "SELECT * FROM (VALUES (10,27),(20,3)) t(region,total)");
}

TEST_F(NativeReadExecutionComparison, SharedJoinReadsOneFilteredDefinitionThroughBothAliases) {
    const TableDefinition table({input("first", "(1,5),(2,3),(NULL,7),(4,-1)"),
        input("second", "(1,5),(1,7),(2,4),(NULL,8),(4,9)")}, fields);
    // The three rows for key 1 yield nine ordered matches, key 2 yields
    // four, and only the positive value survives for key 4.
    compare_shared_join(table, 9, "SELECT * FROM (VALUES "
        "(5,5),(5,5),(5,5),(5,5),(5,7),(5,7),(7,5),(7,5),(7,7),"
        "(3,3),(3,4),(4,3),(4,4),(9,9)) t(a,b)");
}

TEST_F(NativeReadExecutionComparison, SharedJoinPreservesRepeatedFilesInsideTheDefinition) {
    const auto file = input("twice", "(1,5),(2,3),(NULL,8),(4,-1)");
    // The shared definition contains two occurrences of the file. Each
    // qualifying key occurs twice on each side of the self-join.
    compare_shared_join(TableDefinition({file, file}, fields), 8, "SELECT * FROM (VALUES "
        "(5,5),(5,5),(5,5),(5,5),(3,3),(3,3),(3,3),(3,3)) t(a,b)");
}
} // namespace

#include "duckdb_fragment_read.hpp"
#include "duckdb_plan_handoff.hpp"

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    lemo::install_native_planning_sql_conf_runtime(lemo::internal::config::SystemProvider([](const std::string &key) {
        return lemo::internal::config::EnvProvider{}.get(key);
    }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
    return RUN_ALL_TESTS();
}
