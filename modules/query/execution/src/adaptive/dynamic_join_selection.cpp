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

#include "lemo/execution/adaptive/dynamic_join_selection.hpp"
#include "lemo/execution/adaptive/logical_query_stage.hpp"
#include "lemo/execution/adaptive/optimize_shuffle_with_local_read.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/catalyst/optimizer/join_selection_helper.hpp"
#include <algorithm>
namespace lemo::execution::adaptive {
namespace c = catalyst;
namespace {
std::shared_ptr<const MapOutputStatistics> published_map_stats(const c::LogicalPlan::Ptr &plan) {
    auto access = c::CurrentAccess::get();
    const auto logical = access.cast<const LogicalQueryStage>(plan);
    const auto stage = logical ? access.cast<const ShuffleQueryStageExec>(
        OptimizeShuffleWithLocalRead::probe_shuffle_input(logical->physical_spark_plan()))
        : PlanningBorrow<const ShuffleQueryStageExec>{};
    return stage && stage->is_materialized() ? stage->map_stats() : nullptr;
}
size_t nonempty_buckets(const MapOutputStatistics &stats) {
    const auto &bytes = stats.bytes_by_partition_id();
    return std::count_if(bytes.begin(), bytes.end(), [](uint64_t size) { return size > 0; });
}
bool sparse(size_t nonempty, size_t total, double threshold) {
    return total && nonempty && static_cast<double>(nonempty) / total < threshold;
}
}
BroadcastReview review_late_probe(const LateProbeEvidence &evidence, const MapOutputStatistics *probe,
        const MapOutputStatistics *build, double threshold) {
    if (!evidence.optional_left_outer_build_right || !evidence.adaptive_broadcast ||
        !evidence.dynamic_selection || evidence.explicit_strategy || evidence.alternative_strategy ||
        evidence.probe_published || !evidence.build_published || !probe || !build ||
        probe->shuffle_id() == build->shuffle_id()) return BroadcastReview::Skip;
    const auto left = nonempty_buckets(*probe), right = nonempty_buckets(*build);
    // For LeftOuter the sparse build branch takes precedence over the probe.
    if (!right || sparse(right, build->bytes_by_partition_id().size(), threshold))
        return BroadcastReview::Keep;
    return sparse(left, probe->bytes_by_partition_id().size(), threshold)
        ? BroadcastReview::WouldReject : BroadcastReview::Keep;
}
bool DynamicJoinSelection::has_many_empty_partitions(const MapOutputStatistics &stats) const {
    return sparse(nonempty_buckets(stats), stats.bytes_by_partition_id().size(),
        conf()->non_empty_partition_ratio_for_broadcast_join());
}
bool DynamicJoinSelection::prefer_shuffled_hash_join(const MapOutputStatistics &stats) const {
    const auto maximum = conf()->adaptive_max_shuffled_hash_join_local_map_threshold();
    return conf()->advisory_partition_size_in_bytes() <= maximum &&
        std::all_of(stats.bytes_by_partition_id().begin(), stats.bytes_by_partition_id().end(),
            [maximum](uint64_t size) { return maximum >= 0 && size <= static_cast<uint64_t>(maximum); });
}
std::optional<c::JoinStrategyHint> DynamicJoinSelection::select_join_strategy(const c::Join &join, bool is_left) const {
    const auto stats = published_map_stats(is_left ? join.left() : join.right());
    if (!stats) return {};
    const bool many_empty = has_many_empty_partitions(*stats);
    const bool can_broadcast = is_left ? c::JoinSelectionHelper::can_build_broadcast_left(join.join_type())
        : c::JoinSelectionHelper::can_build_broadcast_right(join.join_type());
    const auto other_stats = published_map_stats(is_left ? join.right() : join.left());
    const bool other_many_empty = other_stats && has_many_empty_partitions(*other_stats);
    auto access = c::CurrentAccess::get();
    const bool outer_or_anti = access.cast<const c::LeftOuter>(join.join_type()) ||
        access.cast<const c::RightOuter>(join.join_type()) || access.cast<const c::LeftAnti>(join.join_type());
    const bool demote = many_empty && can_broadcast ? !outer_or_anti :
        other_many_empty && can_broadcast ? outer_or_anti : false;
    const bool prefer = prefer_shuffled_hash_join(*stats);
    if (demote && prefer) return c::SHUFFLE_HASH;
    if (demote) return c::NO_BROADCAST_HASH;
    if (prefer) return c::PREFER_SHUFFLE_HASH;
    return {};
}
DynamicJoinSelection::Ptr DynamicJoinSelection::apply(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    const auto defaults = c::FieldRead<StoredDefaults>::read(access, fields_.get<0>());
    // No ineffective-rule cache: publication can change without changing the logical tree.
    return plan->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        const auto join = c::CurrentAccess::get().cast<const c::Join>(node);
        if (!join || !c::ExtractEquiJoinKeys::unapply(*join, defaults)) return {};
        auto hint = join->hint();
        bool changed = false;
        if (!hint.left_hint || !hint.left_hint->strategy) {
            if (const auto strategy = select_join_strategy(*join, true)) {
                auto info = hint.left_hint.value_or(c::HintInfo{});
                info.strategy = strategy; hint.left_hint = info; changed = true;
            }
        }
        if (!join->hint().right_hint || !join->hint().right_hint->strategy) {
            if (const auto strategy = select_join_strategy(*join, false)) {
                auto info = join->hint().right_hint.value_or(c::HintInfo{});
                info.strategy = strategy; hint.right_hint = info; changed = true;
            }
        }
        if (!changed) return {};
        auto access = c::CurrentAccess::get();
        return c::NodeFactory<c::Join>::make(access, join->left(), join->right(), join->join_type(), join->condition(), hint);
    });
}
} // namespace lemo::execution::adaptive
