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
