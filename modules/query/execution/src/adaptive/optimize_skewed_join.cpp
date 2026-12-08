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
// C++ adaptation of Spark 4.0.1 OptimizeSkewedJoin.scala and Utils.median,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/adaptive/optimize_skewed_join.hpp"
#include "lemo/execution/adaptive/shuffle_partitions_util.hpp"
#include "lemo/execution/adaptive/optimize_shuffle_with_local_read.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include <algorithm>
#include <limits>
namespace lemo::execution::adaptive {
namespace c = catalyst;
SkewJoinChildWrapper::GCArgs SkewJoinChildWrapper::prepare(PlanningOwnerAccess &access, Ptr plan) {
    if (!plan) throw std::invalid_argument("SkewJoinChildWrapper requires its protected plan");
    return {LeafExecNode::prepare_base(access), access.member(plan)};
}
SparkPlan::Ptr SkewJoinChildWrapper::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("SkewJoinChildWrapper remains a physical leaf");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<SkewJoinChildWrapper>::make(access, plan());
}
SparkPlan::Ptr SkewJoinChildWrapper::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("SkewJoinChildWrapper has no expressions");
    return copy_with_children({});
}
bool SkewJoinChildWrapper::same_parameters(const SparkPlan &other) const {
    return plan()->fast_equals(*static_cast<const SkewJoinChildWrapper &>(other).plan());
}
PlanningRDD::Ptr SkewJoinChildWrapper::do_execute() const {
    throw std::logic_error("SkewJoinChildWrapper is a planning-only node");
}
OptimizeSkewedJoin::GCArgs OptimizeSkewedJoin::prepare(PlanningOwnerAccess &access,
        PlanningBorrow<const exchange::EnsureRequirements> requirements) {
    if (!requirements) throw std::invalid_argument("OptimizeSkewedJoin requires its actual EnsureRequirements");
    return {access.member(requirements)};
}
int64_t OptimizeSkewedJoin::get_skew_threshold(int64_t median) const {
    return std::max(conf()->skew_join_skewed_partition_threshold(),
        spark_double_to_long(static_cast<double>(median) * conf()->skew_join_skewed_partition_factor()));
}
int64_t OptimizeSkewedJoin::median_size(const std::vector<int64_t> &sizes) {
    if (sizes.empty()) throw std::logic_error("skew join median requires nonempty reducer statistics");
    auto sorted = sizes;
    std::sort(sorted.begin(), sorted.end());
    const auto middle = sorted.size() / 2;
    return std::max<int64_t>(sorted.size() % 2 ? sorted[middle] : spark_long_add(sorted[middle], sorted[middle - 1]) / 2, 1);
}
int64_t OptimizeSkewedJoin::target_size(const std::vector<int64_t> &sizes, int64_t threshold) const {
    int64_t sum = 0, count = 0;
    for (auto size : sizes) if (size <= threshold) { sum = spark_long_add(sum, size); ++count; }
    const auto advisory = conf()->advisory_partition_size_in_bytes();
    return count ? std::max(advisory, sum / count) : advisory;
}
PlanningBorrow<const ShuffleQueryStageExec> OptimizeSkewedJoin::shuffle_stage(const Ptr &plan) {
    auto stage = c::CurrentAccess::get().cast<const ShuffleQueryStageExec>(plan);
    if (stage && stage->is_materialized() && stage->map_stats() &&
            stage->shuffle()->shuffle_origin() == exchange::ShuffleOrigin::ENSURE_REQUIREMENTS) return stage;
    return {};
}
std::optional<std::pair<SparkPlan::Ptr, SparkPlan::Ptr>> OptimizeSkewedJoin::try_optimize_join_children(
        PlanningBorrow<const ShuffleQueryStageExec> left, PlanningBorrow<const ShuffleQueryStageExec> right,
        c::JoinType::Ptr type) const {
    auto access = c::CurrentAccess::get();
    const bool inner = access.cast<const c::Inner>(type) || access.cast<const c::Cross>(type);
    const bool split_left = inner || access.cast<const c::LeftSemi>(type) ||
        access.cast<const c::LeftAnti>(type) || access.cast<const c::LeftOuter>(type);
    const bool split_right = inner || access.cast<const c::RightOuter>(type);
    if (!split_left && !split_right) return {};
    const auto left_stats = left->map_stats(), right_stats = right->map_stats();
    const auto &left_bytes = left_stats->bytes_by_partition_id(), &right_bytes = right_stats->bytes_by_partition_id();
    if (left_bytes.size() != right_bytes.size()) throw std::logic_error("skew join reducer counts differ");
    if (left_bytes.size() > size_t(INT32_MAX)) throw std::overflow_error("skew join reducers exceed Spark Int domain");
    std::vector<int64_t> left_sizes, right_sizes;
    for (auto size : left_bytes) left_sizes.push_back(spark_long(size));
    for (auto size : right_bytes) right_sizes.push_back(spark_long(size));
    const auto left_threshold = get_skew_threshold(median_size(left_sizes));
    const auto right_threshold = get_skew_threshold(median_size(right_sizes));
    const auto left_target = target_size(left_sizes, left_threshold), right_target = target_size(right_sizes, right_threshold);
    PartitionSpecs left_specs, right_specs;
    bool optimized = false;
    const auto parts = [&](PlanningBorrow<const ShuffleQueryStageExec> stage, int32_t shuffle,
            int32_t reducer, int64_t size, bool skew, int64_t target) {
        if (skew) {
            auto split = ShufflePartitionsUtil::create_skew_partition_specs(shuffle, reducer, target,
                [stage](int32_t id, int32_t partition) {
                    return stage->runtime()->map_sizes_for_reduce_id(stage->shuffle(), id, partition);
                });
            if (split) { optimized = true; return *split; }
        }
        return PartitionSpecs{std::make_shared<const CoalescedPartitionSpec>(reducer, reducer + 1, size)};
    };
    for (size_t i = 0; i < left_sizes.size(); ++i) {
        const auto reducer = static_cast<int32_t>(i);
        auto left_parts = parts(left, left_stats->shuffle_id(), reducer, left_sizes[i],
            split_left && left_sizes[i] > left_threshold, left_target);
        auto right_parts = parts(right, right_stats->shuffle_id(), reducer, right_sizes[i],
            split_right && right_sizes[i] > right_threshold, right_target);
        for (const auto &l : left_parts) for (const auto &r : right_parts) {
            left_specs.push_back(l); right_specs.push_back(r);
        }
    }
    if (!optimized) return {};
    auto left_read = c::NodeFactory<AQEShuffleReadExec>::make(access, left, std::move(left_specs));
    auto right_read = c::NodeFactory<AQEShuffleReadExec>::make(access, right, std::move(right_specs));
    return std::pair<Ptr, Ptr>{c::NodeFactory<SkewJoinChildWrapper>::make(access, left_read),
        c::NodeFactory<SkewJoinChildWrapper>::make(access, right_read)};
}
SparkPlan::Ptr OptimizeSkewedJoin::optimize_skew_join(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("OptimizeSkewedJoin requires a physical plan");
    auto access = c::CurrentAccess::get();
    const auto output_project = access.cast<const ProjectExec>(plan);
    const auto terminal = output_project ? OptimizeShuffleWithLocalRead::probe_shuffle_input(plan) : plan;
    const auto restore_project = [&](const Ptr &original, const Ptr &input, const Ptr &replacement) -> Ptr {
        if (original == input) return replacement;
        const auto wrapper = access.cast<const SkewJoinChildWrapper>(replacement);
        return c::NodeFactory<SkewJoinChildWrapper>::make(access, original->with_new_children({wrapper->plan()}));
    };
    return plan->transform_up([&](const Ptr &node) -> std::optional<Ptr> {
        if (auto join = access.cast<const joins::SortMergeJoinExec>(node); join && !join->is_skew_join()) {
            auto left_sort = access.cast<const SortExec>(join->left()), right_sort = access.cast<const SortExec>(join->right());
            if (!left_sort || !right_sort) return {};
            const bool allow_projection = node == terminal && !left_sort->global() && !right_sort->global() &&
                access.cast<const c::Inner>(join->join_type()) &&
                join->left_keys().size() == 1 && join->right_keys().size() == 1;
            const auto left_input = allow_projection ?
                OptimizeShuffleWithLocalRead::probe_shuffle_input(left_sort->child()) : left_sort->child();
            const auto right_input = allow_projection ?
                OptimizeShuffleWithLocalRead::probe_shuffle_input(right_sort->child()) : right_sort->child();
            auto left = shuffle_stage(left_input), right = shuffle_stage(right_input);
            if (!left || !right) return {};
            if (auto children = try_optimize_join_children(left, right, join->join_type()))
                return join->with_skew_join_children(
                    left_sort->with_new_children({restore_project(left_sort->child(),left_input,children->first)}),
                    right_sort->with_new_children({restore_project(right_sort->child(),right_input,children->second)}), true);
        } else if (auto join = access.cast<const joins::ShuffledHashJoinExec>(node); join && !join->is_skew_join()) {
            const auto type = join->join_type();
            const bool allow_projection = node == terminal &&
                (access.cast<const c::InnerLike>(type) || access.cast<const c::LeftOuter>(type) ||
                    access.cast<const c::RightOuter>(type)) &&
                join->left_keys().size() == 1 && join->right_keys().size() == 1;
            const auto left_input = allow_projection ? OptimizeShuffleWithLocalRead::probe_shuffle_input(join->left()) : join->left();
            const auto right_input = allow_projection ? OptimizeShuffleWithLocalRead::probe_shuffle_input(join->right()) : join->right();
            auto left = shuffle_stage(left_input), right = shuffle_stage(right_input);
            if (!left || !right) return {};
            if (auto children = try_optimize_join_children(left, right, join->join_type())) {
                return join->with_skew_join_children(restore_project(join->left(),left_input,children->first),
                    restore_project(join->right(),right_input,children->second), true);
            }
        }
        return {};
    });
}
SparkPlan::Ptr OptimizeSkewedJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("OptimizeSkewedJoin requires a physical plan");
    if (!conf()->skew_join_enabled()) return plan;
    auto optimized = optimize_skew_join(plan);
    const auto requirements = c::CurrentAccess::get().local(requirements_);
    const auto distribution = requirements->required_distribution();
    const bool valid = distribution ? exchange::ValidateRequirements::validate(*optimized, *distribution) :
        exchange::ValidateRequirements::validate(*optimized);
    const auto unwrap = [](const Ptr &node) -> std::optional<Ptr> {
        if (auto wrapper = c::CurrentAccess::get().cast<const SkewJoinChildWrapper>(node)) return wrapper->plan();
        return {};
    };
    if (valid) return optimized->transform(unwrap);
    if (conf()->adaptive_force_optimize_skewed_join()) return requirements->apply(optimized)->transform(unwrap);
    return plan;
}
} // namespace lemo::execution::adaptive
