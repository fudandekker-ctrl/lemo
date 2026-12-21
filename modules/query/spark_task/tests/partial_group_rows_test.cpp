#include "gtest_runner.hpp"
#include "../src/partial_group_rows.hpp"

namespace {
using namespace lemo;
class PartialGroupRows : public testing::Test {
protected:
    ColumnField key{37, "k", {TypeKind::BigInt}, true};
    TableDefinition table;
    TableStatistics &file = table.file_statistics["a"];
    ColumnStatistics &column = file.columns[key.id];
    std::vector<physical::SourceRange> ranges{{"a", {}}};
    physical::PhysicalSourcePartition task{0, {{0, {}}}};

    void SetUp() override {
        file.rows = 100;
        column.type = key.type;
        column.minimum = -5;
        column.maximum = 4;
        column.null_count = 0;
        column.range_evidence = column.null_evidence = column.ndv_evidence =
            {StatisticsOrigin::ParquetFooter, StatisticsUnavailable::None};
    }
    partial_group_detail::Rows rows() {
        return partial_group_detail::task_rows(table, ranges, task, key);
    }
};

TEST_F(PartialGroupRows, ExtremaOnlyBoundTheDomain) {
    EXPECT_EQ(rows().upper, 10u);
    EXPECT_FALSE(rows().point);
    column.maximum = 100000;
    EXPECT_EQ(rows().upper, 100u);
    EXPECT_FALSE(rows().point);
    column.maximum = 4;
    column.range_exact = false;
    EXPECT_EQ(rows().upper, 100u);
}

TEST_F(PartialGroupRows, WholeFileNdvAddsOneNullGroup) {
    column.null_count = 20;
    column.distinct_count = 4;
    EXPECT_EQ(rows().point, 5u);
    EXPECT_EQ(rows().upper, 11u);
    EXPECT_FALSE(rows().exact);
    column.distinct_count = 11;
    EXPECT_FALSE(rows().point);
    column.distinct_count = 1;
    EXPECT_FALSE(rows().point);
    column.distinct_count = 4;
    column.null_evidence = {};
    EXPECT_FALSE(rows().point);
    EXPECT_EQ(rows().upper, 11u);
}

TEST_F(PartialGroupRows, EmptySingletonAndAllNullAreExact) {
    file.rows = 0;
    EXPECT_TRUE(rows().exact);
    EXPECT_EQ(rows().point, 0u);
    file.rows = 100;
    column.maximum = column.minimum;
    column.null_count = 3;
    EXPECT_TRUE(rows().exact);
    EXPECT_EQ(rows().point, 2u);
    column.minimum.reset();
    column.maximum.reset();
    column.null_count = 100;
    EXPECT_TRUE(rows().exact);
    EXPECT_EQ(rows().point, 1u);
}

TEST_F(PartialGroupRows, SliceRetainsOnlyContainment) {
    column.distinct_count = 7;
    task.slices.front().rows = physical::ReadRange{1, 5};
    EXPECT_EQ(rows().upper, 4u);
    EXPECT_FALSE(rows().point);
    task.slices.front().rows = physical::ReadRange{1, 90};
    EXPECT_EQ(rows().upper, 10u);
    EXPECT_FALSE(rows().point);
    task.slices.front().rows = physical::ReadRange{1, 101};
    EXPECT_FALSE(rows().upper);
}

TEST_F(PartialGroupRows, PackedOverlappingOccurrencesCannotSumNdv) {
    column.distinct_count = 7;
    table.file_statistics["b"] = file;
    ranges.push_back({"b", {}});
    task.slices.push_back({1, {}});
    EXPECT_EQ(rows().upper, 20u);
    EXPECT_FALSE(rows().point);
    ranges[1].location = "a";
    EXPECT_EQ(rows().upper, 20u);
    EXPECT_FALSE(rows().point);
}

TEST_F(PartialGroupRows, FullSignedRangeAndPackedOverflow) {
    column.minimum = INT64_MIN;
    column.maximum = INT64_MAX;
    column.null_count.reset();
    file.rows = UINT64_MAX;
    EXPECT_EQ(rows().upper, UINT64_MAX);
    task.slices.push_back({0, {}});
    EXPECT_FALSE(rows().upper);
}

TEST_F(PartialGroupRows, MissingFactsDoNotBecomeZero) {
    column.type = {TypeKind::SmallInt};
    EXPECT_EQ(rows().upper, 100u);
    file.rows_known = false;
    EXPECT_FALSE(rows().upper);
    file.rows_known = true;
    key.type = {TypeKind::Date};
    EXPECT_FALSE(rows().upper);
    key.type = {TypeKind::BigInt};
    ranges.front().location = "missing";
    EXPECT_FALSE(rows().upper);
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
