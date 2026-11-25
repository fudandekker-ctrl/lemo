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

// Spark 4.0.1 ShufflePartitionsUtil.scala, coalescePartitions overloads/attachDataSize.
// Fixed commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/shuffle_partition_spec.hpp"
#include "lemo/rdd/map_output_statistics.hpp"
namespace lemo::execution::adaptive {
// JVM Long arithmetic, including wrapping sums and saturating Double.toLong.
// Kept explicit because native MapOutputStatistics uses unsigned byte storage.
int64_t spark_long(uint64_t);
int64_t spark_long_add(int64_t, int64_t);
int64_t spark_double_to_long(double);
class ShufflePartitionsUtil final {
public:
    using Statistics = std::vector<std::shared_ptr<const MapOutputStatistics>>;
    static std::vector<PartitionSpecs> coalesce_partitions(const Statistics &,
        const std::vector<std::optional<PartitionSpecs>> &, int64_t advisory_target_size,
        int32_t min_num_partitions, int64_t min_partition_size);
};
} // namespace lemo::execution::adaptive
