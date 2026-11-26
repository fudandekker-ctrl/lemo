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
// C++ adaptation of Spark 4.0.1 bucketing/CoalesceBucketsInJoin.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/bucketing/coalesce_buckets_in_join.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include <algorithm>
namespace lemo::execution::bucketing {
namespace c = catalyst;
bool ExtractJoinWithBuckets::has_scan_operation(SparkPlan::Ptr plan) {
    auto access = c::CurrentAccess::get();
    while (true) {
        if (auto node = access.cast<const FilterExec>(plan)) plan = node->child();
        else if (auto node = access.cast<const ProjectExec>(plan)) plan = node->child();
        else if (auto node = access.cast<const joins::BroadcastHashJoinExec>(plan))
            plan = node->build_side() == c::BuildLeft ? node->right() : node->left();
        else if (auto node = access.cast<const joins::BroadcastNestedLoopJoinExec>(plan))
            plan = node->build_side() == c::BuildLeft ? node->right() : node->left();
        else if (auto node = access.cast<const FileSourceScanExec>(plan)) return node->relation()->bucket_spec().has_value();
        else return false;
    }
}
std::optional<c::BucketSpec> ExtractJoinWithBuckets::get_bucket_spec(SparkPlan::Ptr plan) {
    return plan->collect_first<c::BucketSpec>([](const SparkPlan::Ptr &node) -> std::optional<c::BucketSpec> {
        if (auto scan = c::CurrentAccess::get().cast<const FileSourceScanExec>(node);
                scan && scan->relation()->bucket_spec() && !scan->optional_num_coalesced_buckets()) return scan->relation()->bucket_spec();
        return {};
    });
}
bool ExtractJoinWithBuckets::satisfies_output_partitioning(const SparkPlan::Expressions &keys, c::PartitioningPtr partitioning) {
    auto access = c::CurrentAccess::get();
    if (auto hash = access.cast<const c::HashPartitioning>(partitioning); hash && hash->expressions().size() == keys.size()) {
        for (auto expression : hash->expressions())
            if (std::none_of(keys.begin(), keys.end(), [&](const auto &key) { return key->semantic_equals(*expression); })) return false;
        return true;
    }
    if (auto collection = access.cast<const c::PartitioningCollection>(partitioning))
        for (auto part : collection->partitionings()) if (satisfies_output_partitioning(keys, part)) return true;
    return false;
}
std::optional<ExtractJoinWithBuckets::Result> ExtractJoinWithBuckets::unapply(SparkPlan::Ptr plan) {
    auto join = c::CurrentAccess::get().cast<const joins::ShuffledJoin>(plan);
    if (!join || !has_scan_operation(join->left()) || !has_scan_operation(join->right()) ||
        !satisfies_output_partitioning(join->left_keys(), join->left()->output_partitioning()) ||
        !satisfies_output_partitioning(join->right_keys(), join->right()->output_partitioning())) return {};
    auto left = get_bucket_spec(join->left()), right = get_bucket_spec(join->right());
    if (!left || !right || left->num_buckets == right->num_buckets) return {};
    const auto small = std::min(left->num_buckets, right->num_buckets), large = std::max(left->num_buckets, right->num_buckets);
    if (small <= 0) throw std::logic_error("invalid source bucket count");
    if (large % small) return {};
    return Result{join, left->num_buckets, right->num_buckets};
}
CoalesceBucketsInJoin::Ptr CoalesceBucketsInJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("CoalesceBucketsInJoin requires a physical plan");
    if (!conf()->coalesce_buckets_in_join_enabled()) return plan;
    return plan->transform([&](const Ptr &node) -> std::optional<Ptr> {
        auto extracted = ExtractJoinWithBuckets::unapply(node); if (!extracted) return {};
        const auto [join, left, right] = *extracted;
        const auto small = std::min(left, right), large = std::max(left, right);
        if (large / small > conf()->coalesce_buckets_in_join_max_bucket_ratio()) return {};
        auto access = c::CurrentAccess::get();
        if (!access.cast<const joins::SortMergeJoinExec>(join)) {
            auto hash = access.cast<const joins::ShuffledHashJoinExec>(join);
            if (!hash || (small == left ? hash->build_side() == c::BuildRight : hash->build_side() == c::BuildLeft)) return {};
        }
        const auto update = [&](Ptr child) {
            return child->transform_up([&](const Ptr &node) -> std::optional<Ptr> {
                if (auto scan = access.cast<const FileSourceScanExec>(node); scan && scan->relation()->bucket_spec())
                    return scan->with_bucket_options(small, scan->disable_bucketed_scan());
                return {};
            });
        };
        return join->with_new_children(small != left ? SparkPlan::Children{update(join->left()), join->right()} :
            SparkPlan::Children{join->left(), update(join->right())});
    });
}
} // namespace lemo::execution::bucketing
