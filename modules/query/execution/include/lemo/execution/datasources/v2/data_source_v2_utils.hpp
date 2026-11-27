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
#pragma once
#include "lemo/catalyst/catalog/staging_table_catalog.hpp"
#include "lemo/execution/metric/sql_metrics.hpp"
namespace lemo::execution::datasources::v2 {
// Only the needed source companion method is translated here. This does not
// claim DataSourceV2Utils's readers, writers or staged commit execution.
class DataSourceV2Utils final {
public:
    static metric::SQLMetricMap commit_metrics(SparkContext &, PlanningBorrow<const catalyst::StagingTableCatalog>);
private:
    DataSourceV2Utils() = delete;
};
} // namespace lemo::execution::datasources::v2
