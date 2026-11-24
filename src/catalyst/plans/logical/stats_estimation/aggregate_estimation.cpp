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
#include "cspark/catalyst/plans/logical/stats_estimation/aggregate_estimation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
std::optional<Statistics> AggregateEstimation::estimate(const Aggregate &aggregate, const StatisticsOptions &options) {
    const auto child = aggregate.child()->stats(options);
    bool column_stats_exist = true;
    for (const auto &expression : aggregate.grouping_expressions()) {
        const auto attribute = CurrentAccess::get().cast<const Attribute>(expression);
        if (!attribute) { column_stats_exist = false; break; }
        const auto column = child.attribute_stats.get(*attribute);
        if (!column || !column->has_count_stats()) { column_stats_exist = false; break; }
    }
    // Preserve source order: colStatsExist is computed before rowCountsExist,
    // but the latter is checked even if the former is false.
    if (!EstimationUtils::row_counts_exist({aggregate.child()}, options) || !column_stats_exist) return {};
    BigInt rows = 1;
    for (const auto &expression : aggregate.grouping_expressions()) {
        const auto attribute = CurrentAccess::get().cast<const Attribute>(expression);
        const auto column = child.attribute_stats.get(*attribute).value();
        rows *= *column.distinct_count + (*column.null_count > 0 ? 1 : 0);
    }
    if (aggregate.grouping_expressions().empty()) rows = 1;
    else if (child.row_count.value() < rows) rows = child.row_count.value();
    const auto aliases = EstimationUtils::get_alias_stats(aggregate.expressions().to_vector(), child.attribute_stats, rows, options.constant_evaluator);
    auto entries = child.attribute_stats.iterator();
    entries.insert(entries.end(), aliases.begin(), aliases.end());
    const auto output_stats = EstimationUtils::get_output_map(AttributeMap<ColumnStat>(std::move(entries)), aggregate.output());
    return Statistics(EstimationUtils::get_output_size(aggregate.output(), rows, output_stats), rows, output_stats);
}
} // namespace cspark::catalyst
