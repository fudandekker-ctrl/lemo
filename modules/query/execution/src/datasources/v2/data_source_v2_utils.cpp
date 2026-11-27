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
// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/data_source_v2_utils.hpp"
namespace lemo::execution::datasources::v2 {
metric::SQLMetricMap DataSourceV2Utils::commit_metrics(SparkContext &context, PlanningBorrow<const catalyst::StagingTableCatalog> catalog) {
    if (!catalog) throw std::invalid_argument("commitMetrics requires its staging catalog");
    metric::SQLMetricMap result;
    for (auto metric : catalog->supported_custom_metrics()) {
        if (!metric) throw std::invalid_argument("null staging commit metric");
        auto name = metric->name();
        result[std::move(name)] = metric::SQLMetrics::create_v2_custom_metric(context, *metric);
    }
    return result;
}
} // namespace lemo::execution::datasources::v2
