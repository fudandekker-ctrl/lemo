#include "gtest_runner.hpp"
/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/plans/logical/statistics.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
#include <limits>

namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
void check(bool value, const std::string &message) { if (!value) throw std::runtime_error(message); }
void statistics_contracts() {
    const BigInt huge = BigInt(1) << 256;
    check((huge * huge) / huge == huge, "planning counters must exceed 128 bits without truncation");
    Statistics unknown(huge * huge), empty(0, BigInt(0));
    check(!unknown.row_count && empty.row_count && *empty.row_count == 0, "unknown cardinality differs from zero");
    check(Statistics::dummy().size_in_bytes == std::numeric_limits<int64_t>::max(), "upstream DUMMY size");
    check(!Statistics::dummy().row_count && !Statistics::dummy().is_runtime, "DUMMY does not invent row count/runtime");
    check(Statistics(10, BigInt(2), {}, true).is_runtime, "runtime statistics flag");
    check(Statistics(1024).simple_string() == "sizeInBytes=1024.0 B", "bytes unit threshold");
    check(Statistics(2048, BigInt(12345)).simple_string() == "sizeInBytes=2.0 KiB, rowCount=1.23E+4", "diagnostic units/precision");
    check(Statistics(0, BigInt(9995)).simple_string() == "sizeInBytes=0.0 B, rowCount=1.00E+4", "HALF_UP carry");
    check(Statistics(BigInt(1) << 64).simple_string() == "sizeInBytes=16.0 EiB", "BigInt EiB diagnostic");
    check(Statistics(BigInt(1) << 100).simple_string() == "sizeInBytes=1.27E+30 B", "large byte scientific diagnostic");
    check(Statistics(0, BigInt(0)).to_string() == "Statistics(sizeInBytes=0.0 B, rowCount=0)", "zero diagnostic");
}
void column_contracts() {
    ColumnStat old;
    check(!old.has_count_stats() && !old.has_min_max_stats() && !old.has_len_stats() && old.version == 2, "unknown optional fields");
    old.distinct_count = 50; old.null_count = 20;
    old.min = duckdb::Value::INTEGER(1); old.max = duckdb::Value::INTEGER(100);
    old.avg_len = 4; old.max_len = 4;
    check(old.has_count_stats() && old.has_min_max_stats() && old.has_len_stats(), "field presence gates");
    auto scaled = old.update_count_stats(100, 33);
    check(scaled.distinct_count == 17 && scaled.null_count == 7 && scaled.min->GetValue<int>() == 1, "ceil scaling and preserved fields");
    ColumnStat updated = old;
    updated.distinct_count = 10; updated.null_count = 1;
    updated.min = duckdb::Value::INTEGER(12); updated.avg_len = 8;
    scaled = old.update_count_stats(100, 33, &updated);
    check(scaled.distinct_count == 17 && scaled.null_count == 1 && scaled.min->GetValue<int>() == 12 && scaled.avg_len == 8,
        "old-stat numerator, updated 1 unchanged, updated non-count fields retained");
    updated.distinct_count = 0;
    check(old.update_count_stats(100, 33, &updated).distinct_count == 0, "updated zero not rescaled");
    updated.distinct_count.reset();
    check(!old.update_count_stats(100, 33, &updated).distinct_count, "updated unknown retained");
    check(old.update_count_stats(100, 200) == old, "row growth does not scale counts");
    check(old.update_count_stats(100, 0).distinct_count == 0, "known empty output");
    check(EstimationUtils::update_stat(100, 33, {}, BigInt(10)) == 10, "missing old stat does not fabricate scaling");
    const BigInt huge = BigInt(1) << 256;
    const BigInt decimal_huge("10000000000000000000000000000000000000000");
    check(EstimationUtils::update_stat(decimal_huge * 3, decimal_huge + 1, BigInt(3), BigInt(3)) == 1,
        "Scala HALF_EVEN intermediate rounding precedes CEILING; exact rational ceil would incorrectly return 2");
    check(EstimationUtils::update_stat(huge * 3, huge, huge * 2, huge * 2) == BigInt("77194726158210796949047323339125271902179989777093709359638389338608753093291"),
        "arbitrary precision context follows old-stat decimal digit count");
    check(EstimationUtils::update_stat(BigInt("30000000000000000000000000000000000000000"), BigInt("10000000000000000000000000000000000000001"), BigInt("3"), BigInt("3")) == BigInt("1"), "decimal context fixture 0");
    check(EstimationUtils::update_stat(BigInt("10000000000000000000000000000000000000000000000000000000000000000000007"), BigInt("1000000000000000000000000000000000000000000000000000000000000000000013"), BigInt("12345"), BigInt("12345")) == BigInt("1235"), "decimal context fixture 1");
    check(EstimationUtils::update_stat(BigInt("10000000000000000000000000000000000000000000000000000000000000000000007"), BigInt("1000000000000000000000000000000000000000000000000000000000000000000013"), BigInt("100000000000000000000000000000000000000000000000003"), BigInt("100000000000000000000000000000000000000000000000003")) == BigInt("10000000000000000000000000000000000000000000000001"), "decimal context fixture 2");
    check(EstimationUtils::update_stat(BigInt("10000000000000000000000000000000000000007"), BigInt("1000000000000000000000000000000000000009"), BigInt("99"), BigInt("99")) == BigInt("10"), "decimal context fixture 3");
    check(EstimationUtils::update_stat(BigInt("10000000000000000000000000000000000000007"), BigInt("0"), BigInt("1000000000000000000000000000000000000000000007"), BigInt("1000000000000000000000000000000000000000000007")) == BigInt("0"), "decimal context fixture 4");
    check(EstimationUtils::update_stat(BigInt("100"), BigInt("-33"), BigInt("50"), BigInt("50")) == BigInt("-16"), "decimal context fixture 5");
    check(EstimationUtils::update_stat(BigInt("-100"), BigInt("-101"), BigInt("50"), BigInt("50")) == BigInt("51"), "decimal context fixture 6");
    ColumnStat equal = old;
    check(equal == old, "native bound equality");
    equal.min = duckdb::Value::BIGINT(1);
    check(!(equal == old), "bound SQL type is part of equality");
    equal = old; equal.min = duckdb::Value(duckdb::LogicalType::INTEGER);
    auto null_bound = equal;
    check(equal == null_bound && equal.has_min_max_stats(), "defined native NULL differs from absent optional bound");
    null_bound.min.reset();
    check(!(equal == null_bound), "absent versus defined native NULL");
}
void output_and_histogram_contracts() {
    auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto b = make<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto renamed = a->with_name("renamed")->with_nullability(false);
    ColumnStat stat; stat.distinct_count = 3; stat.null_count = 0;
    AttributeMap<ColumnStat> input({{a, stat}});
    auto output = EstimationUtils::get_output_map(input, {renamed, b});
    check(output.size() == 1 && output.get(*a)->distinct_count == 3 && !output.contains(*b), "output map filters by ExprId, not spelling");
    check(output.iterator()[0].first == renamed, "output representative retained with current name/nullability");
    check(Statistics(100, BigInt(3), input) == Statistics(100, BigInt(3), output), "statistics map equality uses attribute identity");
    check(!(Statistics(100, BigInt(3), input) == Statistics(100, BigInt(3), input, true)), "runtime flag participates in equality");
    Histogram first{10, {{1, 5, 3}, {5, 9, 4}}};
    auto second = first;
    check(first == second && first.hash_code() == second.hash_code(), "histogram deep equality and hash");
    second.bins[1].ndv = 5;
    check(!(first == second), "histogram NDV participates in equality");
    stat.histogram = first;
    auto changed = stat; changed.histogram = second;
    check(!(stat == changed), "column equality includes histogram bins");
}
}

TEST(CatalystStatistics, StatisticsContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { statistics_contracts(); });
}

TEST(CatalystStatistics, ColumnContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { column_contracts(); });
}

TEST(CatalystStatistics, OutputAndHistogramContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { output_and_histogram_contracts(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
