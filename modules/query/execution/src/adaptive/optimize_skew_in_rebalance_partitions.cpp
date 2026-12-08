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

#include "lemo/execution/adaptive/optimize_skew_in_rebalance_partitions.hpp"
#include "lemo/execution/adaptive/shuffle_partitions_util.hpp"
#include <algorithm>
namespace lemo::execution::adaptive {
namespace c = catalyst;
PartitionSpecs OptimizeSkewInRebalancePartitions::optimize_skewed_partitions(
        PlanningBorrow<const ShuffleQueryStageExec> stage, int32_t shuffle, const std::vector<uint64_t> &bytes, int64_t target) const {
    const auto factor = conf()->adaptive_rebalance_partitions_small_partition_factor();
    if (bytes.size() > size_t(INT32_MAX)) throw std::overflow_error("Shuffle reducers exceed Spark Int domain");
    PartitionSpecs specs;
    for (size_t i = 0; i < bytes.size(); ++i) {
        const auto reducer = static_cast<int32_t>(i);
        const auto size = spark_long(bytes[i]);
        if (size > target) {
            // Lexical owner-local facade only. The utility never retains this
            // Borrow or provider; the existing runtime reads selected facts.
            auto parts = ShufflePartitionsUtil::create_skew_partition_specs(shuffle, reducer, target,
                [stage](int32_t id, int32_t partition) {
                    return stage->runtime()->map_sizes_for_reduce_id(stage->shuffle(), id, partition);
                }, factor);
            if (parts) { specs.insert(specs.end(), parts->begin(), parts->end()); continue; }
        }
        specs.push_back(std::make_shared<const CoalescedPartitionSpec>(reducer, reducer + 1, size));
    }
    return specs;
}
OptimizeSkewInRebalancePartitions::Ptr OptimizeSkewInRebalancePartitions::try_optimize_skewed_partitions(
        PlanningBorrow<const ShuffleQueryStageExec> stage) const {
    const auto default_advisory = conf()->advisory_partition_size_in_bytes();
    const auto advisory = stage->advisory_partition_size().value_or(default_advisory);
    const auto stats = stage->map_stats();
    if (!stats || std::all_of(stats->bytes_by_partition_id().begin(), stats->bytes_by_partition_id().end(),
            [advisory](uint64_t size) { return spark_long(size) <= advisory; })) return stage;
    auto specs = optimize_skewed_partitions(stage, stats->shuffle_id(), stats->bytes_by_partition_id(), advisory);
    if (specs.size() == stats->bytes_by_partition_id().size()) return stage;
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<AQEShuffleReadExec>::make(access, stage, std::move(specs));
}
OptimizeSkewInRebalancePartitions::Ptr OptimizeSkewInRebalancePartitions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("OptimizeSkewInRebalancePartitions requires a plan");
    if (!conf()->adaptive_optimize_skews_in_rebalance_partitions_enabled()) return plan;
    auto access = c::CurrentAccess::get();
    const auto optimize = [&](const auto &self, const Ptr &node) -> Ptr {
        // Source replanning can apply this rule before final Stage optimization.
        // A selected read already owns this occurrence's partition specs.
        if (access.cast<const AQEShuffleReadExec>(node)) return node;
        const auto stage = access.cast<const ShuffleQueryStageExec>(node);
        if (stage && is_supported(stage->shuffle())) return try_optimize_skewed_partitions(stage);
        SparkPlan::Children children;
        bool changed = false;
        for (const auto &child : node->children()) {
            auto optimized = self(self, child);
            changed |= optimized != child;
            children.push_back(optimized);
        }
        return changed ? node->with_new_children(std::move(children)) : node;
    };
    return optimize(optimize, plan);
}
} // namespace lemo::execution::adaptive
