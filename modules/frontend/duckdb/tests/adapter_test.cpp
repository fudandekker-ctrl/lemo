#include "gtest_runner.hpp"
#include "../src/adapter.hpp"

namespace lemo::duckdb_frontend {
namespace {
SourceBinding orders(const std::string &name) {
    EXPECT_EQ(name, "orders");
    return {name, {{11, "k", {LogicalTypeId::BigInt}, true}, {29, "v", {LogicalTypeId::BigInt}, true}},
            SourceSnapshot{"table-id", 7, "/v7", 31}};
}

TEST(DuckDBFrontend, FixedFieldIdentityAndOrderSurviveWire) {
    auto read = prepare_read("SELECT v AS x, k FROM orders o WHERE k > 1 ORDER BY x DESC LIMIT 4 OFFSET 2", orders);
    auto query = decode_native_query(encode_native_query(read.query));
    ASSERT_EQ(query.relational->relations.size(), 1U);
    EXPECT_EQ(query.relational->relations[0].definition.snapshot->snapshot_id, 31);
    EXPECT_EQ(query.dialect, NativeQueryDialect::Unspecified);
    const auto &block = query.native_blocks.at(0);
    EXPECT_EQ(block.projections.at(0).expression->column_id, 29U);
    EXPECT_EQ(block.projections.at(1).expression->column_id, 11U);
    EXPECT_EQ(block.order.at(0).expression->column_id, 29U);
    EXPECT_TRUE(block.order[0].descending);
    EXPECT_FALSE(block.order[0].nulls_first);
    EXPECT_EQ(block.limit, 4U);
    EXPECT_EQ(block.offset, 2U);
    ASSERT_TRUE(block.filter);
    EXPECT_EQ(block.filter->name, ">");
}
TEST(DuckDBFrontend, ManagedSchemaUsesMasterIdentityAndPreservesSqlAlias) {
    auto resolve = [](const std::string &name) {
        EXPECT_EQ(name, "managed:business:orders");
        auto source = orders("orders");
        source.source_name = name;
        return source;
    };
    const std::pair<const char *, const char *> cases[] = {
        {"SELECT orders.k FROM orders", "orders"}, {"SELECT orders.k FROM business.orders", "orders"},
        {"SELECT o.k FROM business.orders AS o", "o"}};
    for (const auto &[sql, alias] : cases) {
        SCOPED_TRACE(sql);
        auto read = prepare_read(sql, resolve, "business");
        const auto &block = read.query.native_blocks.front();
        EXPECT_EQ(block.inputs.front().alias, alias);
        EXPECT_EQ(block.projections.front().expression->column_id, 11U);
        EXPECT_EQ(read.query.relational->relations.front().definition.snapshot->snapshot_id, 31);
    }
    for (auto sql : {"SELECT * FROM private.orders", "SELECT * FROM local.business.orders",
                     "SELECT * FROM \"managed:private:orders\"", "SELECT * FROM \"private.orders\""}) {
        SCOPED_TRACE(sql);
        EXPECT_THROW(prepare_read(sql, {}, "business"), std::invalid_argument);
    }
    EXPECT_THROW(prepare_read("SELECT * FROM business.orders", {}), std::invalid_argument);
}
TEST(DuckDBFrontend, ExplainUsesRealBoundAggregateSignature) {
    auto read = prepare_read("EXPLAIN SELECT k, count(*) AS n, sum(v) AS total FROM orders GROUP BY k", orders);
    EXPECT_TRUE(read.explain);
    const auto &block = read.query.native_blocks.at(0);
    EXPECT_EQ(block.groups.at(0)->column_id, 11U);
    EXPECT_EQ(block.aggregates.at(0).function, "count_star");
    EXPECT_EQ(block.aggregates.at(1).arguments.at(0)->column_id, 29U);
    EXPECT_FALSE(block.output_schema.at(1).nullable);
    EXPECT_TRUE(block.output_schema.at(2).nullable);
    EXPECT_EQ(block.output_schema.at(2).type, (LogicalType{LogicalTypeId::Decimal, 38, 0}));
}
TEST(DuckDBFrontend, LiteralAndTypedNullNeedNoSource) {
    auto read = prepare_read("SELECT 42 AS n, NULL::BIGINT AS v, 'a;b' AS t", {});
    const auto &block = read.query.native_blocks.at(0);
    EXPECT_TRUE(block.inputs.empty());
    EXPECT_EQ(block.output_schema.at(0).type.kind, LogicalTypeId::Integer);
    EXPECT_EQ(block.output_schema.at(1).type.kind, LogicalTypeId::BigInt);
    EXPECT_TRUE(block.output_schema.at(1).nullable);
    EXPECT_EQ(block.projections.at(2).expression->name, "a;b");
}
TEST(DuckDBFrontend, RejectsExternalAccessBeforeResolution) {
    unsigned calls = 0;
    for (const auto *sql : {"SELECT * FROM read_parquet('file.parquet')", "ATTACH 'data.db'", "LOAD json",
                            "SELECT * FROM orders; SELECT 2", "SELECT (SELECT 1) FROM orders",
                            "SELECT read_blob('secret') FROM orders", "EXPLAIN ANALYZE SELECT 1",
                            "EXPLAIN (FORMAT JSON) SELECT 1"}) {
        SCOPED_TRACE(sql);
        EXPECT_THROW(prepare_read(sql, [&](const auto &name) { ++calls; return orders(name); }), std::invalid_argument);
    }
    EXPECT_EQ(calls, 0U);
}
TEST(DuckDBFrontend, RejectsMissingOrWrongSnapshotAndUnknownField) {
    EXPECT_THROW(prepare_read("FROM orders", [](const auto &name) {
        auto source = orders(name);
        source.snapshot.reset();
        return source;
    }), std::invalid_argument);
    EXPECT_THROW(prepare_read("FROM orders", [](const auto &name) {
        auto source = orders(name);
        source.source_name = "another";
        return source;
    }), std::invalid_argument);
    try {
        prepare_read("SELECT absent FROM orders", orders);
        FAIL() << "unknown field accepted";
    } catch (const std::exception &error) {
        EXPECT_NE(std::string(error.what()).find("absent"), std::string::npos);
    }
    EXPECT_EQ(prepare_read("SELECT * FROM orders", orders).query.native_blocks.at(0).output_schema.size(), 2U);
}
} // namespace
} // namespace lemo::duckdb_frontend

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
