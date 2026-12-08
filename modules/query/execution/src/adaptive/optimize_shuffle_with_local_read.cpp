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

#include "lemo/execution/adaptive/optimize_shuffle_with_local_read.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include <algorithm>
namespace lemo::execution::adaptive {
namespace c = catalyst;
std::vector<exchange::ShuffleOrigin> OptimizeShuffleWithLocalRead::supported_shuffle_origins() const {
    return {exchange::ShuffleOrigin::ENSURE_REQUIREMENTS, exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE};
}
bool OptimizeShuffleWithLocalRead::is_supported(PlanningBorrow<const exchange::ShuffleExchangeLike> shuffle) const {
    return !c::CurrentAccess::get().cast<const c::SinglePartition>(shuffle->output_partitioning()) &&
        AQEShuffleReadRule::is_supported(shuffle);
}
bool OptimizeShuffleWithLocalRead::can_use_local_shuffle_read(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    if (const auto stage = access.cast<const ShuffleQueryStageExec>(plan))
        return stage->map_stats() && is_supported(stage->shuffle());
    if (const auto read = access.cast<const AQEShuffleReadExec>(plan))
        if (const auto stage = access.cast<const ShuffleQueryStageExec>(read->child()))
            return stage->map_stats() && is_supported(stage->shuffle()) &&
                stage->shuffle()->shuffle_origin() == exchange::ShuffleOrigin::ENSURE_REQUIREMENTS;
    return false;
}
std::vector<int32_t> OptimizeShuffleWithLocalRead::equally_divide(int32_t elements, int32_t buckets) {
    // Preserve the source division failure rather than inventing a minimum or
    // silently dropping a malformed zero-parallelism arrangement.
    if (buckets == 0) throw std::domain_error("local shuffle read division by zero");
    const auto per_bucket = elements / buckets;
    const auto remaining = elements % buckets;
    const auto larger = per_bucket == INT32_MAX ? INT32_MIN : per_bucket + 1;
    // On the supported non-negative source domain these products are bounded
    // by elements; the wrapped +1 also preserves Int.MaxValue / 1.
    const auto split_point = larger * remaining;
    std::vector<int32_t> result;
    for (int32_t i = 0; i < remaining; ++i) result.push_back(i * larger);
    for (int32_t i = remaining; i < buckets; ++i) result.push_back(split_point + (i - remaining) * per_bucket);
    return result;
}
PartitionSpecs OptimizeShuffleWithLocalRead::get_partition_specs(
        PlanningBorrow<const ShuffleQueryStageExec> stage, std::optional<int32_t> advisory) {
    const auto shuffle = stage->shuffle();
    const auto mappers = stage->runtime()->num_mappers(shuffle);
    if (mappers <= 0) throw std::logic_error("defined Shuffle mapStats requires numMappers > 0");
    const auto reducers = stage->runtime()->num_partitions(shuffle);
    const auto expected = advisory.value_or(reducers);
    auto splits = expected >= mappers ? equally_divide(reducers, expected / mappers) : equally_divide(mappers, expected);
    PartitionSpecs specs;
    if (expected >= mappers) {
        splits.push_back(reducers);
        for (int32_t map = 0; map < mappers; ++map)
            for (size_t i = 1; i < splits.size(); ++i)
                specs.push_back(std::make_shared<const PartialMapperPartitionSpec>(map, splits[i - 1], splits[i]));
    } else {
        splits.push_back(mappers);
        for (size_t i = 1; i < splits.size(); ++i)
            specs.push_back(std::make_shared<const CoalescedMapperPartitionSpec>(splits[i - 1], splits[i], reducers));
    }
    return specs;
}
PlanningBorrow<const AQEShuffleReadExec> OptimizeShuffleWithLocalRead::create_local_read(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    if (const auto read = access.cast<const AQEShuffleReadExec>(plan)) {
        if (const auto stage = access.cast<const ShuffleQueryStageExec>(read->child()))
            return c::NodeFactory<AQEShuffleReadExec>::make(access, stage,
                get_partition_specs(stage, static_cast<int32_t>(read->partition_specs().size())));
    }
    if (const auto stage = access.cast<const ShuffleQueryStageExec>(plan))
        return c::NodeFactory<AQEShuffleReadExec>::make(access, stage, get_partition_specs(stage, {}));
    throw std::logic_error("local shuffle read requires the original Shuffle Stage");
}
OptimizeShuffleWithLocalRead::Ptr OptimizeShuffleWithLocalRead::create_probe_side_local_read(const Ptr &plan) const {
    return plan->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        auto access = c::CurrentAccess::get();
        const auto join = access.cast<const joins::BroadcastHashJoinExec>(node);
        if (!join) return {};
        const auto rewrite = [&](const Ptr &probe, const Ptr &input) -> Ptr {
            const auto read = create_local_read(input);
            return input == probe ? Ptr(read) : probe->with_new_children({read});
        };
        // Preserve Spark's left eligibility check before matching BuildRight.
        const auto left = probe_shuffle_input(join->left());
        if (can_use_local_shuffle_read(left) && join->build_side() == c::BuildRight)
            return join->with_new_children({rewrite(join->left(), left), join->right()});
        const auto right = probe_shuffle_input(join->right());
        if (can_use_local_shuffle_read(right) && join->build_side() == c::BuildLeft)
            return join->with_new_children({join->left(), rewrite(join->right(), right)});
        return {};
    });
}
OptimizeShuffleWithLocalRead::Ptr OptimizeShuffleWithLocalRead::probe_shuffle_input(const Ptr &probe) {
    auto access = c::CurrentAccess::get();
    const auto project = access.cast<const ProjectExec>(probe);
    if (!project) return probe;
    const auto expressions = project->project_list();
    const bool forwards_columns = std::all_of(expressions.begin(), expressions.end(), [&](const auto &expression) {
        if (access.cast<const c::AttributeReference>(expression)) return true;
        const auto alias = access.cast<const c::Alias>(expression);
        return alias && access.cast<const c::AttributeReference>(alias->child());
    });
    return forwards_columns ? project->child() : probe;
}
OptimizeShuffleWithLocalRead::Ptr OptimizeShuffleWithLocalRead::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("OptimizeShuffleWithLocalRead requires a physical plan");
    if (!conf()->local_shuffle_reader_enabled()) return plan;
    return can_use_local_shuffle_read(plan) ? Ptr(create_local_read(plan)) : create_probe_side_local_read(plan);
}
} // namespace lemo::execution::adaptive
