#include "gtest_runner.hpp"
#include "lemo/common/statistics.hpp"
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
    check(!statistics_has_exact_range(column, {TypeKind::Integer}));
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

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
