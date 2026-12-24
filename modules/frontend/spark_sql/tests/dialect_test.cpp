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
} // namespace lemo::spark_sql

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
