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

#include "lemo/execution/adaptive/coalesce_shuffle_partitions.hpp"
#include "lemo/execution/adaptive/shuffle_partitions_util.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include <cmath>
namespace lemo::execution::adaptive {
namespace c = catalyst;
CoalesceShufflePartitions::GCArgs CoalesceShufflePartitions::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, DefaultParallelism parallelism) {
    if (!session) throw std::invalid_argument("CoalesceShufflePartitions requires its actual query Session");
    return {"org.apache.spark.sql.execution.adaptive.CoalesceShufflePartitions",
        {access.member(session), c::FieldCodec<DefaultParallelism>::store(access, std::move(parallelism))}};
}
sql::internal::SQLConf::Ptr CoalesceShufflePartitions::conf() const {
    const auto session = c::CurrentAccess::get().local(fields_.get<0>());
    // SQLConfHelper's upstream signature is mutable; retain the exact Session
    // identity while the native Session facade exposes a read-only view.
    return std::const_pointer_cast<sql::internal::SQLConf>(session->sql_conf());
}
std::vector<exchange::ShuffleOrigin> CoalesceShufflePartitions::supported_shuffle_origins() const {
    using O = exchange::ShuffleOrigin;
    return {O::ENSURE_REQUIREMENTS, O::REPARTITION_BY_COL, O::REBALANCE_PARTITIONS_BY_NONE, O::REBALANCE_PARTITIONS_BY_COL};
}
bool CoalesceShufflePartitions::is_supported(PlanningBorrow<const exchange::ShuffleExchangeLike> shuffle) const {
    return !c::CurrentAccess::get().cast<const c::SinglePartition>(shuffle->output_partitioning()) && AQEShuffleReadRule::is_supported(shuffle);
}
std::optional<CoalesceShufflePartitions::ShuffleStageInfo> CoalesceShufflePartitions::shuffle_stage_info(const Ptr &plan) {
    auto access = c::CurrentAccess::get();
    if (auto stage = access.cast<const ShuffleQueryStageExec>(plan)) return ShuffleStageInfo{stage, {}};
    if (auto read = access.cast<const AQEShuffleReadExec>(plan))
        if (auto stage = access.cast<const ShuffleQueryStageExec>(read->child())) return ShuffleStageInfo{stage, read->partition_specs()};
    return {};
}
std::vector<CoalesceShufflePartitions::ShuffleStageInfo> CoalesceShufflePartitions::collect_shuffle_stage_infos(const Ptr &plan) {
    if (auto info = shuffle_stage_info(plan)) return {*info};
    std::vector<ShuffleStageInfo> result;
    for (const auto &child : plan->children()) {
        auto infos = collect_shuffle_stage_infos(child); result.insert(result.end(), infos.begin(), infos.end());
    }
    return result;
}
bool CoalesceShufflePartitions::is_exploding_join(const Ptr &plan) {
    auto access = c::CurrentAccess::get();
    return access.cast<const joins::BroadcastNestedLoopJoinExec>(plan) || access.cast<const joins::CartesianProductExec>(plan);
}
bool CoalesceShufflePartitions::children_need_compatible_partitioning(const Ptr &plan) {
    auto access = c::CurrentAccess::get();
    return !(access.cast<const UnionExec>(plan) || access.cast<const joins::CartesianProductExec>(plan) ||
        access.cast<const joins::BroadcastHashJoinExec>(plan) || access.cast<const joins::BroadcastNestedLoopJoinExec>(plan));
}
std::vector<CoalesceShufflePartitions::CoalesceGroup> CoalesceShufflePartitions::collect_coalesce_groups(const Ptr &plan, bool exploding) const {
    auto access = c::CurrentAccess::get();
    if (auto read = access.cast<const AQEShuffleReadExec>(plan))
        if (auto stage = access.cast<const ShuffleQueryStageExec>(read->child()); stage && is_supported(stage->shuffle()))
            return {{collect_shuffle_stage_infos(read), exploding}};
    if (auto unary = access.cast<const UnaryExecNode>(plan)) return collect_coalesce_groups(unary->child(), exploding);
    if (!children_need_compatible_partitioning(plan)) {
        std::vector<CoalesceGroup> result;
        const bool now_exploding = exploding || is_exploding_join(plan);
        for (const auto &child : plan->children()) {
            auto groups = collect_coalesce_groups(child, now_exploding); result.insert(result.end(), groups.begin(), groups.end());
        }
        return result;
    }
    const auto leaves = plan->collect_leaves();
    if (std::all_of(leaves.begin(), leaves.end(), [&](const auto &node) { return bool(access.cast<const ExchangeQueryStageExec>(node)); })) {
        auto stages = collect_shuffle_stage_infos(plan);
        if (std::all_of(stages.begin(), stages.end(), [&](const auto &info) { return is_supported(info.stage->shuffle()); }))
            return {{std::move(stages), exploding || plan->exists([](const Ptr &node) { return is_exploding_join(node); })}};
    }
    return {};
}
int64_t CoalesceShufflePartitions::advisory_partition_size(const CoalesceGroup &group) const {
    if (group.has_exploding_join) return conf()->coalesce_partitions_min_partition_size();
    const auto default_size = conf()->advisory_partition_size_in_bytes();
    if (group.stages.size() == 1) return group.stages[0].stage->advisory_partition_size().value_or(default_size);
    return default_size;
}
CoalesceShufflePartitions::Ptr CoalesceShufflePartitions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("CoalesceShufflePartitions requires a plan");
    if (!conf()->coalesce_shuffle_partitions_enabled()) return plan;
    auto access = c::CurrentAccess::get();
    int32_t minimum;
    if (auto configured = conf()->coalesce_partitions_min_partition_num()) minimum = *configured;
    else if (conf()->coalesce_partitions_parallelism_first()) {
        const auto parallelism = c::FieldRead<StoredParallelism>::read(access, fields_.get<1>());
        if (!parallelism) throw std::logic_error("CoalesceShufflePartitions requires actual SparkContext defaultParallelism");
        minimum = parallelism();
    } else minimum = 1;
    const auto groups = collect_coalesce_groups(plan);
    std::vector<int32_t> minimum_by_group;
    if (groups.size() == 1) minimum_by_group.push_back(std::max(minimum, 1));
    else {
        std::vector<int64_t> sizes;
        int64_t total = 0;
        for (const auto &group : groups) {
            int64_t size = 0;
            for (const auto &info : group.stages) if (auto stats = info.stage->map_stats())
                for (auto bytes : stats->bytes_by_partition_id()) size = spark_long_add(size, spark_long(bytes));
            sizes.push_back(size); total = spark_long_add(total, size);
        }
        for (auto size : sizes) {
            int64_t number = minimum;
            if (total > 0) {
                const auto ratio = minimum * 1.0 * size / total;
                const auto floor = std::floor(ratio);
                number = spark_double_to_long(floor + (ratio - floor >= 0.5 ? 1.0 : 0.0));
            }
            const auto bits = static_cast<uint32_t>(number);
            const auto narrowed = bits <= uint32_t(INT32_MAX) ? static_cast<int32_t>(bits) :
                static_cast<int32_t>(int64_t(bits) - (int64_t(1) << 32));
            minimum_by_group.push_back(std::max(narrowed, 1));
        }
    }
    std::map<int32_t, PartitionSpecs> specs_map;
    for (size_t i = 0; i < groups.size(); ++i) {
        const auto advisory = advisory_partition_size(groups[i]);
        const auto testing = sql::internal::SQLConf::testing_mode();
        if (!testing) throw std::logic_error("CoalesceShufflePartitions requires the testing observation host");
        const auto configured_min = conf()->coalesce_partitions_min_partition_size();
        const auto minimum_size = *testing ? std::min(configured_min, advisory / 5) : configured_min;
        ShufflePartitionsUtil::Statistics stats;
        std::vector<std::optional<PartitionSpecs>> input;
        for (const auto &info : groups[i].stages) { stats.push_back(info.stage->map_stats()); input.push_back(info.specs); }
        const auto specs = ShufflePartitionsUtil::coalesce_partitions(stats, input, advisory, minimum_by_group[i], minimum_size);
        if (!specs.empty()) for (size_t j = 0; j < specs.size(); ++j) specs_map[groups[i].stages[j].stage->id()] = specs[j];
    }
    return specs_map.empty() ? plan : update_shuffle_reads(plan, specs_map);
}
CoalesceShufflePartitions::Ptr CoalesceShufflePartitions::update_shuffle_reads(const Ptr &plan, const std::map<int32_t, PartitionSpecs> &specs) {
    if (auto info = shuffle_stage_info(plan)) {
        auto found = specs.find(info->stage->id());
        if (found == specs.end()) return plan;
        auto access = c::CurrentAccess::get();
        return c::NodeFactory<AQEShuffleReadExec>::make(access, info->stage, found->second);
    }
    return plan->map_children([&](const Ptr &child) { return update_shuffle_reads(child, specs); });
}
} // namespace lemo::execution::adaptive
