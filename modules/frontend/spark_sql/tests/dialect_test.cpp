#include "gtest_runner.hpp"
#include "adapter.hpp"

namespace lemo::spark_sql {
TEST(SparkSqlDialect, SelectAndInsertCarryTheSameCompatibilityRequest) {
    SessionOptions options;
    std::string_view sql = "SELECT 1 AS n; INSERT INTO target SELECT 1 AS n;";
    const auto select = parse_next(sql, options, {});
    ASSERT_TRUE(select && std::holds_alternative<Query>(*select));
    auto read = bind_query(std::get<Query>(*select), {});
    EXPECT_EQ(decode_native_query(encode_native_query(read.query)).dialect, NativeQueryDialect::Spark401V1);

    const auto statement = parse_next(sql, options, {});
    ASSERT_TRUE(statement && std::holds_alternative<InsertQuery>(*statement));
    const auto &insert = std::get<InsertQuery>(*statement);
    SourceBinding target{insert.target, {{1, "n", {LogicalTypeId::BigInt}, true}},
        SourceSnapshot{"target-id", 1, "/metadata/v1", 0}};
    auto write = bind_insert(bind_query(insert.query, {}), std::move(target), insert);
    EXPECT_EQ(decode_statement(encode_statement(write)).query.dialect, NativeQueryDialect::Spark401V1);
}
TEST(SparkSqlDialect, NullOrderDefaultsAndOverridesSurviveQueryEncoding) {
    for (const bool trim : {false, true}) {
        SessionOptions options;
        options.rtrim_enabled = trim;
        std::string_view sql = "SELECT k, ROW_NUMBER() OVER (ORDER BY k DESC, k NULLS LAST) AS rn "
            "FROM VALUES (1), (NULL) AS t(k) ORDER BY k, k DESC NULLS FIRST";
        const auto next = parse_next(sql, options, {});
        ASSERT_TRUE(next && std::holds_alternative<Query>(*next));
        const auto read = bind_query(std::get<Query>(*next), {}, options.ansi_enabled, trim);
        const auto decoded = decode_native_query(encode_native_query(read.query));
        EXPECT_EQ(decoded.dialect, trim ? NativeQueryDialect::Spark401RtrimV1 : NativeQueryDialect::Spark401V1);
        const auto &block = decoded.native_blocks.at(decoded.native_root - 1);
        ASSERT_EQ(block.order.size(), 2U);
        EXPECT_TRUE(block.order[0].nulls_first);
        EXPECT_TRUE(block.order[1].nulls_first);
        ASSERT_EQ(block.windows.size(), 1U);
        const auto &window = block.windows.front();
        ASSERT_EQ(window.order.size(), 2U);
        EXPECT_FALSE(window.order[0].nulls_first);
        EXPECT_FALSE(window.order[1].nulls_first);
    }
}

TEST(SparkSqlDialect, SessionArithmeticAppliesToReadAndWriteUntilReset) {
    SessionOptions options;
    std::string_view sql = "SET spark.sql.ansi.enabled=false; SELECT 9 / 0; INSERT INTO target SELECT 3 AS n;"
        "RESET spark.sql.ansi.enabled; SELECT 9 / 0;";
    ASSERT_TRUE(parse_next(sql, options, {}));
    ASSERT_EQ(options.ansi_enabled, false);
    const auto statement = parse_next(sql, options, {});
    ASSERT_TRUE(statement && std::holds_alternative<Query>(*statement));
    const auto read = bind_query(std::get<Query>(*statement), {}, options.ansi_enabled);
    EXPECT_EQ(read.query.division_policy(), DivisionPolicy::Null);
    EXPECT_EQ(read.query.native_blocks.back().projections.at(0).expression->kind, ExpressionKind::Divide);
    const auto next = parse_next(sql, options, {});
    ASSERT_TRUE(next && std::holds_alternative<InsertQuery>(*next));
    const auto &insert = std::get<InsertQuery>(*next);
    SourceBinding target{insert.target, {{1, "n", {LogicalTypeId::BigInt}, true}},
        SourceSnapshot{"target-id", 1, "/metadata/v1", 0}};
    auto write = bind_insert(bind_query(insert.query, {}, options.ansi_enabled), std::move(target), insert);
    EXPECT_EQ(decode_statement(encode_statement(write)).query.spark_ansi, false);
    ASSERT_TRUE(parse_next(sql, options, {}));
    ASSERT_FALSE(options.ansi_enabled.has_value());
    const auto reset = parse_next(sql, options, {});
    ASSERT_TRUE(reset && std::holds_alternative<Query>(*reset));
    EXPECT_EQ(bind_query(std::get<Query>(*reset), {}, options.ansi_enabled).query.division_policy(), DivisionPolicy::Error);
    EXPECT_EQ(read.query.division_policy(), DivisionPolicy::Null);
}
} // namespace lemo::spark_sql

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
