#include "gtest_runner.hpp"
#include "../src/partial_group_rows.hpp"
#include "../src/partial_shuffle_bytes.hpp"

namespace {
using namespace lemo;
class PartialGroupRows : public testing::Test {
protected:
    LogicalField key{37, "k", {LogicalTypeId::BigInt}, true};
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

TEST_F(PartialGroupRows, OnlyCompleteSlicesWithProvenDomainsGetAnEstimate) {
    column.null_count = 29;
    auto &groups = table.file_row_groups["a"];
    groups = {{0, 25, 1, {{37, key.type, 2, 3, -5, -3}}},
              {25, 25, 1, {{37, key.type, 2, 2, 0, 3}}},
              {50, 25, 1, {{37, key.type, 25, 0}}},
              {75, 25, 1, {}}};
    auto &slice = task.slices.front().rows;
    slice = physical::ReadRange{0, 75};
    EXPECT_EQ(rows().point, 6u);
    EXPECT_FALSE(rows().exact);
    EXPECT_EQ(rows().upper, 11u);
    slice = physical::ReadRange{50, 75};
    EXPECT_EQ(rows().point, 1u);
    slice = physical::ReadRange{1, 25};
    EXPECT_FALSE(rows().point);
    slice = physical::ReadRange{0, 49};
    EXPECT_FALSE(rows().point);
    slice = physical::ReadRange{25, 100};
    EXPECT_FALSE(rows().point);
    slice = physical::ReadRange{0, 50};
    groups[1].distinct[0].minimum = -3;
    EXPECT_FALSE(rows().point);
    groups[0].distinct[0] = groups[1].distinct[0] = {37, key.type, 2, 1, 3, 3};
    EXPECT_EQ(rows().point, 2u);
    groups[1].distinct[0].minimum.reset();
    groups[1].distinct[0].maximum.reset();
    EXPECT_FALSE(rows().point);
    slice = physical::ReadRange{25, 50};
    EXPECT_EQ(rows().point, 2u);
    ++groups[1].distinct[0].field_id;
    EXPECT_FALSE(rows().point);
    --groups[1].distinct[0].field_id;
    groups[1].distinct[0].nulls = 26;
    EXPECT_FALSE(rows().point);
    slice.reset();
    EXPECT_FALSE(rows().point);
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

TEST_F(PartialGroupRows, FileObservationNeedsExactlyOneCompleteMatchingInput) {
    table.snapshot = SourceSnapshot{"table", 1, "v1", 2};
    table.observed_file_groups["a"] = {{{"table", "v1", "a", key.id, key.type,
                                        "approx_count_distinct", duckdb_library_version()}, 7}, 100, 0};
    EXPECT_EQ(rows().upper, 10u);
    EXPECT_EQ(rows().point, 7u);
    EXPECT_FALSE(rows().exact);
    column.distinct_count = 4;
    EXPECT_EQ(rows().point, 4u);
    column.distinct_count.reset();
    auto &sample = table.observed_file_groups.at("a");
    sample.nulls = 5;
    EXPECT_FALSE(rows().point);
    column.null_count = 5;
    EXPECT_EQ(rows().point, 8u);
    sample.ndv.value = 20;
    EXPECT_EQ(rows().point, 11u);
    sample.ndv.value = 7;
    task.slices[0].rows = physical::ReadRange{0, 40};
    EXPECT_FALSE(rows().point);
    task.slices[0].rows.reset();
    task.slices.push_back({0, {}});
    EXPECT_FALSE(rows().point);
    task.slices.pop_back();
    ++file.rows;
    EXPECT_FALSE(rows().point);
    table.file_statistics.clear();
    EXPECT_EQ(rows().point, 8u);
    EXPECT_EQ(rows().upper, 100u);
    sample.ndv.value = 0;
    EXPECT_FALSE(rows().point);
    sample.nulls = 100;
    EXPECT_EQ(rows().point, 1u);
    EXPECT_FALSE(rows().exact);
    for (auto member : {&NdvIdentity::source, &NdvIdentity::revision, &NdvIdentity::coverage,
                        &NdvIdentity::algorithm, &NdvIdentity::version}) {
        auto &id = sample.ndv.identity;
        (id.*member).push_back('x');
        EXPECT_FALSE(rows().point);
        (id.*member).pop_back();
    }
    ++key.id;
    EXPECT_FALSE(rows().point);
}

TEST_F(PartialGroupRows, PackedRegistersRequireCompleteConsistentFiles) {
    table.snapshot = SourceSnapshot{"table", 1, "v1", 2};
    table.file_statistics.clear();
    task.slices.push_back({1, {}});
    ranges.push_back({"b", {}});
    for (auto path : {"a", "b"}) {
        table.observed_file_groups[path] = {{{"table", "v1", path, key.id, key.type,
            "approx_count_distinct", duckdb_library_version()}, 1}, 10, 2, std::string(1024, 0)};
        table.observed_file_groups[path].hll_p10[0] = 1;
    }
    EXPECT_EQ(rows().point, 2u);
    EXPECT_EQ(rows().upper, 20u);
    EXPECT_FALSE(rows().exact);
    auto &b = table.observed_file_groups.at("b");
    b.ndv.value = 2;
    EXPECT_FALSE(rows().point);
    b.ndv.value = 1;
    b.hll_p10[0] = 56;
    EXPECT_FALSE(rows().point);
    b.hll_p10[0] = 0;
    EXPECT_FALSE(rows().point);
    b.hll_p10[1] = 1;
    EXPECT_EQ(rows().point, 3u);
    task.slices[1].rows = physical::ReadRange{0, 5};
    EXPECT_FALSE(rows().point);
    task.slices[1].rows.reset();
    for (auto &entry : table.observed_file_groups) {
        entry.second.hll_p10.assign(1024, 0);
        entry.second.ndv.value = 0;
        entry.second.nulls = 10;
    }
    EXPECT_EQ(rows().point, 1u);
    b.hll_p10.pop_back();
    EXPECT_FALSE(rows().point);
    b.hll_p10.push_back(0);
    b.ndv.identity.revision += "-old";
    EXPECT_FALSE(rows().point);
    table.observed_file_groups.erase("b");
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
    column.type = {LogicalTypeId::SmallInt};
    EXPECT_EQ(rows().upper, 100u);
    file.rows_known = false;
    EXPECT_FALSE(rows().upper);
    file.rows_known = true;
    key.type = {LogicalTypeId::Date};
    EXPECT_FALSE(rows().upper);
    key.type = {LogicalTypeId::BigInt};
    ranges.front().location = "missing";
    EXPECT_FALSE(rows().upper);
}
TEST(PartialShuffleBytes, PlainSlotsUsePhysicalCarriers) {
    using namespace partial_group_detail;
    StorageSchema schema{{1, "key", {StorageTypeId::TinyInt}}, {2, "count", {StorageTypeId::BigInt}},
                  {3, "sum", {StorageTypeId::Uuid}}};
    const auto layout = plain_layout(schema);
    ASSERT_TRUE(layout);
    EXPECT_EQ(layout->key, 4u);
    EXPECT_EQ(layout->states, 24u);
    EXPECT_EQ(layout->values(0), 0u);
    EXPECT_EQ(layout->values(10), 280u);
    EXPECT_EQ(layout->state_values(0), 0u);
    EXPECT_EQ(layout->state_values(10), 240u);
    EXPECT_EQ(layout->state_values(UINT64_MAX / 28 + 1), (UINT64_MAX / 28 + 1) * 24);
    EXPECT_FALSE(layout->state_values(UINT64_MAX / 24 + 1));
    EXPECT_FALSE(layout->values(UINT64_MAX / 28 + 1));
    EXPECT_EQ(plain_width({StorageTypeId::Decimal, 9, 2}), 4u);
    EXPECT_EQ(plain_width({StorageTypeId::Decimal, 10, 2}), 8u);
    EXPECT_EQ(plain_width({StorageTypeId::Decimal, 19, 2}), 16u);
}

TEST(PartialShuffleBytes, UnknownCarrierDoesNotProducePartialTotals) {
    using namespace partial_group_detail;
    EXPECT_FALSE(plain_layout({}));
    EXPECT_FALSE(plain_width({StorageTypeId::Decimal, 39, 0}));
    for (auto kind : {StorageTypeId::Varchar, StorageTypeId::Boolean, StorageTypeId::Blob,
                      StorageTypeId::InternalStruct, StorageTypeId::InternalList}) {
        EXPECT_FALSE(plain_layout({{1, "key", {StorageTypeId::Integer}}, {2, "count", {StorageTypeId::BigInt}},
                                   {3, "other", {kind}}}));
    }
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
