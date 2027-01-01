#pragma once
#include "../../../frontend/duckdb/src/adapter.hpp"
#include "../../../../tests/native_fragment_binding_fixture.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/table/scan.hpp"
#include <duckdb/common/error_data.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/optimizer/optimizer.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/binder.hpp>

namespace {
namespace handoff {
namespace d = duckdb;

// Trusted, fixed-build test input only. A returns no catalog object, Binder,
// expression, connection or SQL text to B. The request contract is independent.
struct BoundRead {
    std::string bytes, environment;
    std::vector<std::string> names;
    d::vector<d::LogicalType> types;
};

BoundRead bind(const std::string &sql, const NativeFragmentSource &source, bool temporary = false) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    register_native_fragment_source(connection, source);
    auto ddl = connection.Query(temporary ? "CREATE TEMP TABLE orders(k BIGINT, v BIGINT)" :
        "CREATE TEMP VIEW orders AS SELECT * FROM lemo_fragment_input_1()");
    if (ddl->HasError()) throw std::runtime_error(ddl->GetError());
    d::Parser parser(*connection.context);
    parser.ParseQuery(sql);
    auto plan = test::bind_fragment(connection, std::move(parser.statements.at(0)), false);
    BoundRead result;
    result.environment = plan.binding_environment;
    result.types = plan.types;
    for (const auto &name : plan.names) result.names.push_back(name.GetIdentifierName());
    connection.context->RunFunctionInTransaction([&] {
        d::MemoryStream stream;
        d::BinarySerializer::Serialize(*plan.root, stream);
        result.bytes.assign(reinterpret_cast<const char *>(stream.GetData()), stream.GetPosition());
    });
    return result;
}

NativeTaskFragment optimize(d::Connection &connection, const BoundRead &input,
        const NativeTaskSource &source, const StorageSchema &output,
        std::optional<uint64_t> expected_estimate = {}) {
    validate_native_binding_environment(connection, input.environment);
    if (input.names.size() != output.size()) throw std::invalid_argument("output width");
    NativeLogicalPlan plan;
    plan.binding_environment = input.environment;
    plan.types = input.types;
    for (size_t i = 0; i < output.size(); ++i) {
        if (input.names[i] != output[i].name) throw std::invalid_argument("output position");
        plan.names.emplace_back(input.names[i]);
    }
    const auto proxy = native_source_definition(source);
    connection.context->RunFunctionInTransaction([&] {
        d::MemoryStream stream(reinterpret_cast<d::data_ptr_t>(const_cast<char *>(input.bytes.data())),
            input.bytes.size());
        d::bound_parameter_map_t parameters;
        plan.root = d::BinaryDeserializer::Deserialize<d::LogicalOperator>(stream, *connection.context, parameters);
        if (stream.GetPosition() != input.bytes.size()) throw std::invalid_argument("trailing plan data");
        plan.root->ResolveOperatorTypes();
    });
    validate_native_fragment_inputs(connection, plan, {proxy});
    connection.context->RunFunctionInTransaction([&] {
        // Allocate every imported table index through B before the optimizer
        // generates more. No query reconstruction or statement binding in B.
        auto binder = d::Binder::CreateBinder(*connection.context);
        auto local = copy_native_logical_plan(*binder, plan);
        d::Optimizer optimizer(*binder, *connection.context);
        local.root = optimizer.Optimize(std::move(local.root));
        local.root->ResolveOperatorTypes();
        if (expected_estimate) {
            // Inspect the optimizer's actual annotation before any call to
            // EstimateCardinality could recompute it from the live registry.
            const auto *scan = local.root.get();
            while (scan->children.size() == 1) scan = scan->children.front().get();
            EXPECT_EQ(scan->type, d::LogicalOperatorType::LOGICAL_GET);
            EXPECT_TRUE(scan->has_estimated_cardinality);
            if (scan->has_estimated_cardinality) EXPECT_EQ(scan->estimated_cardinality, *expected_estimate);
        }
        plan = std::move(local);
    });
    validate_native_fragment_inputs(connection, plan, {proxy});
    return native_task_fragment(serialize_native_fragment(connection, plan), {source}, output);
}
} // namespace handoff

class PlanHandoff : public DuckDBFragmentRead {
protected:
    static constexpr const char *projection_sql = "SELECT k, v AS a, v AS b FROM orders";

    static NativeQuery frontend(const TableDefinition &table, const std::string &sql) {
        return duckdb_frontend::prepare_read(sql, [&](const auto &names) {
            EXPECT_EQ(names, std::vector<std::string>{"orders"});
            return std::vector<SourceBinding>{source_binding("orders", table)};
        }).query;
    }

    void compare(bool groups, const std::string &predicate, const std::string &expected_rows) {
        auto table = groups ? orders(true) : orders_definition();
        if (!groups) {
            table.files = {root / "left.parquet", root / "right.parquet"};
            const std::string rows[] = {"(1,4),(1,6),(2,10),(2,NULL),(3,NULL)",
                                        "(3,NULL),(4,12),(4,-1),(NULL,7),(0,50)"};
            for (size_t i = 0; i < table.files.size(); ++i) {
                const auto &file = table.files[i];
                oracle->query("COPY (SELECT k::BIGINT k, v::BIGINT v FROM (VALUES " + rows[i] +
                    ") t(k,v)) TO " + sql_string(file.string()) + " (FORMAT PARQUET, FIELD_IDS {k:11, v:29})");
                auto &stats = table.file_statistics[file.string()];
                stats.data_bytes = fs::file_size(file);
                stats.rows = 5;
            }
        } else {
            // Only size is supplied by the manifest. Read row counts from
            // the real footer instead of asserting a known zero.
            table.file_statistics.at(table.files.front().string()).rows_known = false;
        }
        TableCatalog fixed{{"orders", table}};
        const auto partitions = groups ? 4u : 1u;
        NativePlanningOptions options;
        if (groups) {
            options.source_partition_bytes = 1;
            collect_managed_row_groups(fixed, 1, {});
            const auto &file = table.files.front().string();
            ASSERT_EQ(fixed.at("orders").file_row_groups.at(file).size(), 2u);
            ASSERT_EQ(fixed.at("orders").file_statistics.at(file).rows, 4096u);
        }
        const auto sql = std::string(projection_sql) + " WHERE " + predicate;
        const auto query = frontend(table, sql);
        ASSERT_NO_FATAL_FAILURE(check_binding(query));
        const fragment_job_detail::ReadContract contract(query, JoinStrategy::Auto);
        const auto control = application->compile_fragment_job(query, fixed, partitions, [] {}, false, options);
        ASSERT_NO_FATAL_FAILURE(expect_local_delivery("control", control, expected_rows));

        // Use only the existing split layout of an unfiltered scan. Do not
        // transplant a Job, a validation certificate or the control calculation.
        const auto scan = application->compile_fragment_job(frontend(table, projection_sql), fixed,
            partitions, [] {}, false, options);
        ASSERT_NO_FATAL_FAILURE(check_splits(scan, table, groups));
        ExecutionPlan graph;
        graph.snapshots = scan.snapshots;
        graph.partition_count = scan.partition_count;
        auto &stage = graph.stages.emplace_back();
        stage.tasks = scan.stages.front().tasks;
        const NativeTaskSource source{1, "orders", scalar_storage_schema(table.schema)};
        const auto proxy = native_source_definition(source);
        const auto input = handoff::bind(sql, proxy);
        {
            duckdb::DuckDB database(nullptr);
            duckdb::Connection receiver(database);
            register_native_fragment_source(receiver, proxy, groups ? 4096 : 10);
            stage.native_fragment = handoff::optimize(receiver, input, source, expected);
        }
        ASSERT_EQ(stage.native_fragment->partitioning.scope, NativePartitionScope::RowLocal);
        ASSERT_NO_THROW(validate_plan(graph));
        // The native scan signature has neither Catalog snapshot nor field
        // IDs. Independently pinned expectations must reject both changes.
        auto changed = table;
        ++changed.snapshot->snapshot_id;
        const fragment_job_detail::ReadContract stale(frontend(changed, sql), JoinStrategy::Auto);
        EXPECT_THROW(stale.validate(graph, partitions), std::invalid_argument);
        changed = table;
        changed.schema.at(1).id = 99;
        const fragment_job_detail::ReadContract other_field(frontend(changed, sql), JoinStrategy::Auto);
        EXPECT_THROW(other_field.validate(graph, partitions), std::invalid_argument);
        ASSERT_TRUE(contract.validate(graph, partitions).empty());
        ASSERT_NO_FATAL_FAILURE(expect_local_delivery("restored", graph, expected_rows));
    }
};

TEST_F(PlanHandoff, PackedFilesKeepNonNullRows) {
    compare(false, "v IS NOT NULL",
        "SELECT * FROM (VALUES (1,4,4),(1,6,6),(2,10,10),(4,12,12),(4,-1,-1),(NULL,7,7),(0,50,50)) t(k,a,b)");
}

TEST_F(PlanHandoff, SameLayoutKeepsOppositePredicateAndDuplicates) {
    compare(false, "v IS NULL", "SELECT * FROM (VALUES (2,NULL,NULL),(3,NULL,NULL),(3,NULL,NULL)) t(k,a,b)");
}

TEST_F(PlanHandoff, NoMatchingRowsStillDeliverAnEmptyFile) {
    // Both columns contain NULL, never in the same row. Neither predicate
    // alone is empty, and the scan must still run with its original inputs.
    compare(false, "k IS NULL AND v IS NULL", "SELECT 1::BIGINT k, 2::BIGINT a, 2::BIGINT b WHERE FALSE");
}

TEST_F(PlanHandoff, SplitRowGroupsUseOneRestoredComputation) {
    compare(true, "v IS NOT NULL", "SELECT * FROM (VALUES (NULL,2,2),(1,3,3),(1,3,3)) t(k,a,b)");
}

TEST_F(PlanHandoff, IdenticalPlanUsesEachReceiversScanEstimate) {
    const NativeTaskSource source{1, "orders", scalar_storage_schema(orders_definition().schema)};
    const auto proxy = native_source_definition(source);
    const auto input = handoff::bind(projection_sql, proxy);
    for (uint64_t rows : {10u, 4096u}) {
        SCOPED_TRACE(rows);
        duckdb::DuckDB database(nullptr);
        duckdb::Connection receiver(database);
        register_native_fragment_source(receiver, proxy, rows);
        EXPECT_NO_THROW(handoff::optimize(receiver, input, source, expected, rows));
    }
}

TEST_F(PlanHandoff, ReceiverRequiresLocalSourceAndMatchingOutput) {
    const NativeTaskSource source{1, "orders", scalar_storage_schema(orders_definition().schema)};
    const auto proxy = native_source_definition(source);
    const auto temporary = handoff::bind(projection_sql, proxy, true);
    const auto good = handoff::bind(projection_sql, proxy);
    duckdb::DuckDB database(nullptr);
    duckdb::Connection receiver(database);
    register_native_fragment_source(receiver, proxy);
    try {
        handoff::optimize(receiver, temporary, source, expected);
        FAIL() << "A's temporary table unexpectedly resolved in B";
    } catch (const duckdb::Exception &error) {
        const duckdb::ErrorData data(error);
        ASSERT_EQ(data.Type(), duckdb::ExceptionType::CATALOG) << error.what();
        EXPECT_EQ(data.ExtraInfo().at("error_subtype"), "MISSING_ENTRY");
        EXPECT_EQ(data.ExtraInfo().at("name"), "orders");
    }
    auto wrong = good;
    std::swap(wrong.names[1], wrong.names[2]);
    EXPECT_THROW(handoff::optimize(receiver, wrong, source, expected), std::invalid_argument);
    auto port = source;
    ++port.port;
    EXPECT_THROW(handoff::optimize(receiver, good, port, expected), std::invalid_argument);
    EXPECT_NO_THROW(handoff::optimize(receiver, good, source, expected));
}

TEST_F(PlanHandoff, SemanticEnvironmentMismatchPrecedesOptimization) {
    const NativeTaskSource source{1, "orders", scalar_storage_schema(orders_definition().schema)};
    const auto proxy = native_source_definition(source);
    const auto input = handoff::bind(projection_sql, proxy);
    duckdb::DuckDB database(nullptr);
    duckdb::Connection receiver(database);
    register_native_fragment_source(receiver, proxy);
    ASSERT_FALSE(receiver.Query("SET default_order = 'DESC'")->HasError());
    EXPECT_THROW(handoff::optimize(receiver, input, source, expected), std::invalid_argument);
    ASSERT_FALSE(receiver.Query("RESET default_order")->HasError());
    EXPECT_NO_THROW(handoff::optimize(receiver, input, source, expected));
}
} // namespace
