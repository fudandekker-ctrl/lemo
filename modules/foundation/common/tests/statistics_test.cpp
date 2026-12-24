#include "gtest_runner.hpp"
#include "lemo/common/ndv.hpp"
#include <stdexcept>

namespace {
void check(bool value) {
    if (!value) throw std::runtime_error("format-independent statistics contract");
}
}

static int run_contract() {
    using namespace lemo;
    ColumnStatistics column;
    column.null_count = 1;
    column.null_evidence = {StatisticsOrigin::FullScan, StatisticsUnavailable::None};
    column.minimum = 2;
    column.maximum = 7;
    for (const auto origin : {StatisticsOrigin::Unknown, StatisticsOrigin::Provided,
         StatisticsOrigin::ParquetFooter, StatisticsOrigin::FullScan,
         StatisticsOrigin::Derived, StatisticsOrigin::TypeModel}) {
        column.range_evidence = {origin, StatisticsUnavailable::None};
        check(statistics_has_exact_range(column, {}) ==
            (origin == StatisticsOrigin::ParquetFooter || origin == StatisticsOrigin::FullScan ||
             origin == StatisticsOrigin::Derived));
    }
    column.range_evidence = {StatisticsOrigin::Derived, StatisticsUnavailable::BudgetExceeded};
    check(!statistics_has_exact_range(column, {}));
    column.range_evidence.unavailable = StatisticsUnavailable::None;
    column.range_exact = false;
    check(!statistics_has_exact_range(column, {}));
    column.range_exact = true;
    check(!statistics_has_exact_range(column, {LogicalTypeId::Integer}));
    column.maximum.reset();
    check(!statistics_has_exact_range(column, {}));
    column.maximum = 7;
    TableStatistics file{3, 90};
    file.columns.emplace(1, column);
    TableStatistics total;
    add_statistics(total, file);
    add_statistics(total, file);
    check(total.rows == 6 && total.data_bytes == 180 && total.columns.at(1).null_count == 2 &&
        total.columns.at(1).minimum == 2 && total.columns.at(1).maximum == 7 &&
        !total.columns.at(1).distinct_count);
    auto unknown = file;
    unknown.columns.clear();
    unknown.column_evidence = {StatisticsOrigin::Unknown, StatisticsUnavailable::NotCollected};
    add_statistics(total, unknown);
    check(total.rows == 9 && !total.columns.at(1).minimum && !total.columns.at(1).null_count);
    ColumnStatistics empty;
    derive_trivial_ndv(empty, 0);
    check(empty.distinct_count == 0);
    auto single = column;
    single.maximum = single.minimum;
    derive_trivial_ndv(single, 3);
    check(single.distinct_count == 1);
    TableStatistics full{UINT64_MAX, 0};
    bool overflow = false;
    try { add_statistics(full, file); } catch (const std::runtime_error &) { overflow = true; }
    check(overflow && full.rows == UINT64_MAX);
    return 0;
}

TEST(StatisticsContract, ExactStatisticsAggregationAndRejection) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

namespace {
using namespace lemo;

TEST(NdvContract, ExactZeroUnknownAndContradictions) {
    TableStatistics input{5, 0};
    LogicalField key{7, "key", {LogicalTypeId::BigInt}};
    auto &column = input.columns[key.id];
    const auto read = [&] { return Ndv::source(input, key); };
    EXPECT_EQ(read().kind(), NdvKind::Unknown);
    column.distinct_count = 0;
    column.ndv_evidence = {StatisticsOrigin::ParquetFooter, StatisticsUnavailable::RequiresScan};
    EXPECT_FALSE(read().for_cost());
    EXPECT_EQ(read().evidence().unavailable, StatisticsUnavailable::RequiresScan);
    column.ndv_evidence = column.null_evidence = {StatisticsOrigin::FullScan, StatisticsUnavailable::None};
    column.null_count = 5;
    EXPECT_EQ(read().kind(), NdvKind::Exact);
    EXPECT_EQ(read().exact(), 0u);
    column.null_count = 3;
    EXPECT_FALSE(read().exact());
    column.distinct_count = 3;
    EXPECT_EQ(read().evidence().unavailable, StatisticsUnavailable::InvalidMetadata);
    column.distinct_count = 2;
    EXPECT_EQ(read().for_cost(), 2u);
    column.null_count = 6;
    EXPECT_FALSE(read().for_cost());
    column.type = {LogicalTypeId::Integer};
    EXPECT_EQ(read().evidence().unavailable, StatisticsUnavailable::UnsupportedType);
}

TEST(NdvContract, InexactEndpointsDoNotProveSingletonEvenAfterMerge) {
    TableStatistics input{5, 0};
    auto &column = input.columns[7];
    column.minimum = column.maximum = 9;
    column.null_count = 0;
    column.null_evidence = column.range_evidence = {StatisticsOrigin::ParquetFooter, StatisticsUnavailable::None};
    column.range_exact = false;
    derive_trivial_ndv(column, input.rows);
    EXPECT_FALSE(column.distinct_count);
    auto total = input;
    add_statistics(total, input);
    EXPECT_FALSE(total.columns.at(7).distinct_count);
    column.range_exact = true;
    column.null_evidence = {};
    derive_trivial_ndv(column, input.rows);
    EXPECT_FALSE(column.distinct_count);
    total = input;
    add_statistics(total, input);
    EXPECT_FALSE(total.columns.at(7).distinct_count);
}

TEST(NdvContract, EstimateIsCostOnlyAndRequiresMatchingIdentity) {
    const NdvIdentity expected{"table", "snapshot-2", "file-A:0-100", 7, {LogicalTypeId::Integer}, "hll", "v1"};
    const auto read = [&](NdvIdentity id) { return Ndv::estimate({id, 42}, expected, 100, 10); };
    const auto valid = read(expected);
    EXPECT_EQ(valid.kind(), NdvKind::Approximate);
    EXPECT_EQ(valid.for_cost(), 42u);
    EXPECT_FALSE(valid.exact());
    for (auto member : {&NdvIdentity::source, &NdvIdentity::revision, &NdvIdentity::coverage,
                        &NdvIdentity::algorithm, &NdvIdentity::version}) {
        auto changed = expected;
        changed.*member = "different";
        EXPECT_FALSE(read(changed).for_cost());
        changed.*member = "";
        EXPECT_EQ(read(changed).evidence().unavailable, StatisticsUnavailable::IncompleteMetadata);
    }
    auto changed = expected;
    changed.field_id++;
    EXPECT_FALSE(read(changed).for_cost());
    changed = expected;
    changed.type = {LogicalTypeId::BigInt};
    EXPECT_FALSE(read(changed).for_cost());
    EXPECT_FALSE(Ndv::estimate({expected, 91}, expected, 100, 10).for_cost());
    EXPECT_FALSE(Ndv::estimate({expected, 0}, expected, 100, 10).for_cost());
    EXPECT_FALSE(Ndv::estimate({expected, 0}, expected, 100, 101).for_cost());
    EXPECT_EQ(Ndv::estimate({expected, 0}, expected, 100, 100).for_cost(), 0u);
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
