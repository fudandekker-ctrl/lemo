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
#include "cspark/catalyst/plans/logical/stats_estimation/project_estimation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
std::optional<Statistics> ProjectEstimation::estimate(const Project &project, const StatisticsOptions &options) {
    if (!EstimationUtils::row_counts_exist({project.child()}, options)) return {};
    const auto child = project.child()->stats(options);
    const auto rows = child.row_count.value();
    const auto aliases = EstimationUtils::get_alias_stats(project.expressions().to_vector(), child.attribute_stats, rows, options.constant_evaluator);
    auto entries = child.attribute_stats.iterator();
    entries.insert(entries.end(), aliases.begin(), aliases.end());
    const auto output_stats = EstimationUtils::get_output_map(AttributeMap<ColumnStat>(std::move(entries)), project.output());
    auto result = child;
    result.size_in_bytes = EstimationUtils::get_output_size(project.output(), rows, output_stats);
    result.attribute_stats = output_stats;
    return result;
}
} // namespace cspark::catalyst
