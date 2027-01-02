#include "gtest_runner.hpp"
#include "lemo/common/query_trace.h"
#include <iostream>
#include <sstream>
#include "source_statistics_contracts.hpp"
#include "../src/query/query_internal.hpp"
#include "lemo/native_planning/detail/fragment_read.hpp"
#include "lemo/native_planning/task.hpp"
#include <duckdb.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/expression/star_expression.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/planner/planner.hpp>

namespace {
namespace d = duckdb;
namespace bridge = lemo::native_query_detail;
const lemo::LogicalSchema logical_schema{{1, "key", {lemo::LogicalTypeId::BigInt}, false},
    {2, "payload", {lemo::LogicalTypeId::Varchar}, true}};
lemo::NativeSourceLayout reversed_layout() {
    return {lemo::scalar_storage_schema({logical_schema[1], logical_schema[0]}), {1, 0}};
}
template<class F> void refuses(F action, const char *reason) {
    try { action(); FAIL() << "expected refusal: " << reason; }
    catch (const std::invalid_argument &error) {
        EXPECT_NE(std::string(error.what()).find(reason), std::string::npos) << error.what();
    }
}

TEST(NativeSourceBridgeContract, FileDecimalCoverageDoesNotAuthorizeWholeSourceRanges) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    const lemo::LogicalSchema schema{{37, "amount", {lemo::LogicalTypeId::Decimal, 9, 2}, true}};
    lemo::TableDefinition fixed({"first.parquet", "second.parquet"}, schema);
    fixed.snapshot = lemo::SourceSnapshot{"table", 1, "metadata", 2};
    fixed.statistics.emplace();
    fixed.statistics->rows = 6;
    for (const auto &file : fixed.files) {
        auto &stats = fixed.file_statistics[file.string()];
        stats.rows = 3;
        auto &column = stats.columns[37];
        column.type = schema.front().type;
        column.decimal_range = lemo::DecimalStatisticsRange{-123, 234};
        column.range_evidence = {lemo::StatisticsOrigin::ParquetFooter, lemo::StatisticsUnavailable::None};
        column.range_exact = file == fixed.files.front();
        column.distinct_count = column.range_exact ? 2 : 4;
        column.ndv_evidence = column.range_evidence;
    }
    std::ostringstream log;
    struct RestoreTrace {
        std::streambuf *buffer;
        int previous;
        ~RestoreTrace() {
            lemo_query_trace_exchange(previous);
            std::clog.rdbuf(buffer);
        }
    } restore{std::clog.rdbuf(log.rdbuf()), lemo_query_trace_exchange(1)};
    bridge::bind_fixed_source(connection, {1, "decimal-source", "s", fixed}, {{"decimal-source", fixed}}, false, {});
    const auto text = log.str();
    EXPECT_NE(text.find(R"("fixed_files":2)"), std::string::npos) << text;
    EXPECT_NE(text.find(R"("files_with_distinct_count":1)"), std::string::npos) << text;
    EXPECT_NE(text.find(R"("files_with_exact_range":1)"), std::string::npos) << text;
    EXPECT_NE(text.find(R"("usable":0)"), std::string::npos) << text;
}

TEST(NativeSourceBridgeContract, RestoredProxyRequiresAValidPinBeforePublishingTheScan) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    lemo::TableDefinition table({}, logical_schema);
    table.empty_source = true;
    table.snapshot = lemo::SourceSnapshot{"table", 1, "metadata", 2};
    const lemo::BoundRelation relation{7, "fixed-source", "s", table};
    bridge::RestoredScan scan(connection, relation);
    EXPECT_EQ(scan.proxy().port, 7u);
    refuses([&] { (void)bridge::logical_source(connection, 7); }, "source not registered");
    table.statistics.emplace();
    table.statistics->rows_known = true;
    table.statistics->rows = 1;
    refuses([&] { (void)std::move(scan).bind({{relation.table, table}}); }, "nonzero row statistics");
    refuses([&] { (void)bridge::logical_source(connection, 7); }, "source not registered");
    table.statistics->rows = 0;
    const auto task = std::move(scan).bind({{relation.table, table}});
    EXPECT_EQ(task.schema, lemo::scalar_storage_schema(logical_schema));
    EXPECT_NO_THROW((void)bridge::logical_source(connection, task.port));
}

TEST(NativeSourceBridgeContract, PhysicalLayoutRejectsInvalidMappingAndFieldContracts) {
    d::DuckDB database(nullptr);
    const lemo::TableDefinition fixed({"metadata-only.parquet"}, logical_schema);
    const lemo::BoundRelation relation{1, "fixed-source", "s", fixed};
    const lemo::TableCatalog catalog{{relation.table, fixed}};
    for (unsigned mutation = 0; mutation < 6; ++mutation) {
        d::Connection connection(database);
        auto layout = reversed_layout();
        if (mutation == 0) layout.logical_to_physical.pop_back();
        if (mutation == 1) layout.logical_to_physical = {1, 1};
        if (mutation == 2) layout.logical_to_physical = {2, 0};
        if (mutation == 3) layout.physical_schema[1].name = "foreign";
        if (mutation == 4) layout.physical_schema[1].type = {lemo::StorageTypeId::Integer};
        if (mutation == 5) layout.physical_schema[1].nullable = true;
        lemo::NativePlanningOptions options;
        options.source_layout = [layout](const std::string &, const lemo::TableDefinition &) {
            return std::optional<lemo::NativeSourceLayout>{layout};
        };
        refuses([&] { bridge::bind_fixed_source(connection, relation, catalog, false, options); },
            mutation == 0 ? "mapping width" : mutation < 3 ? "mapping position" : "logical field mismatch");
        // A failed layout must not publish a partial source into this context.
        options.source_layout = [](const std::string &, const lemo::TableDefinition &) {
            return std::optional<lemo::NativeSourceLayout>{reversed_layout()};
        };
        EXPECT_NO_THROW(bridge::bind_fixed_source(connection, relation, catalog, false, options));
    }
}

TEST(NativeSourceBridgeContract, LogicalReferenceRestoresOriginalOrderOverPhysicalPermutation) {
    d::DuckDB database(nullptr); d::Connection connection(database);
    const lemo::TableDefinition fixed({"metadata-only.parquet"}, logical_schema);
    const lemo::BoundRelation relation{1, "fixed-source", "s", fixed};
    const lemo::TableCatalog catalog{{relation.table, fixed}};
    refuses([&] { (void)bridge::logical_source(connection, 1); }, "source not registered");
    lemo::NativePlanningOptions options;
    options.source_layout = [](const std::string &, const lemo::TableDefinition &) {
        return std::optional<lemo::NativeSourceLayout>{reversed_layout()};
    };
    const auto physical = bridge::bind_fixed_source(connection, relation, catalog, false, options);
    EXPECT_EQ(physical.schema, reversed_layout().physical_schema);
    EXPECT_EQ(physical.identity, relation.table); EXPECT_EQ(physical.port, relation.id);
    connection.context->RunFunctionInTransaction([&] {
        auto select = d::make_uniq<d::SelectNode>();
        select->from_table = bridge::logical_source(connection, 1);
        select->select_list.push_back(d::make_uniq<d::StarExpression>());
        auto statement = d::make_uniq<d::SelectStatement>(); statement->node = std::move(select);
        d::Planner planner(*connection.context); planner.CreatePlan(std::move(statement));
        ASSERT_TRUE(planner.plan); ASSERT_EQ(planner.types.size(), 2U); ASSERT_EQ(planner.names.size(), 2U);
        EXPECT_EQ(planner.types[0], d::LogicalType::BIGINT); EXPECT_EQ(planner.types[1], d::LogicalType::VARCHAR);
        EXPECT_EQ(planner.names[0].GetIdentifierName(), "key"); EXPECT_EQ(planner.names[1].GetIdentifierName(), "payload");
    });
    refuses([&] { bridge::bind_fixed_source(connection, relation, catalog, false, options); }, "source already registered");
    // Only metadata and binding are used: the declared file is never opened.
}
TEST(NativeSourceBridgeContract, StatisticsRemainConnectionLocalAndRequireExactEvidence) {
    // The existing metadata-only fixture had no caller. Register it here as a
    // direct contract: real bind/copy/optimizer metadata, no source execution.
    const lemo::TableCatalog tables{{"l", lemo::TableDefinition({"metadata-only.parquet"}, logical_schema)}};
    EXPECT_NO_THROW(lemo::test::verify_native_source_statistics(tables));
}

}
