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
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <algorithm>
#include <unordered_map>
#include <set>
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"

namespace lemo::execution::exchange {
namespace c = catalyst;
namespace {
bool contains_hash_partitioning(const c::PartitioningPtr &partitioning) {
    auto access = c::CurrentAccess::get();
    if (access.cast<const c::HashPartitioning>(partitioning)) return true;
    if (const auto collection = access.cast<const c::PartitioningCollection>(partitioning))
        for (const auto &member : collection->partitionings())
            if (contains_hash_partitioning(member)) return true;
    return false;
}
}

EnsureRequirements::StoredOptions EnsureRequirements::store_options(PlanningOwnerAccess &access,
        EnsureRequirementsOptions options) {
    return {options.num_shuffle_partitions, options.default_num_shuffle_partitions, options.max_single_partition_bytes,
        options.shuffle_spec.require_all_cluster_keys_for_co_partition,
        c::FieldCodec<c::StatisticsOptions>::store(access, std::move(options.statistics)), options.reuse_hash_partitioning};
}
EnsureRequirementsOptions EnsureRequirements::read_options(PlanningOwnerAccess &access, const StoredOptions &stored) {
    return {std::get<0>(stored), std::get<1>(stored), std::get<2>(stored), {std::get<3>(stored)},
        c::FieldRead<typename c::FieldCodec<c::StatisticsOptions>::Stored>::read(access, std::get<4>(stored)), std::get<5>(stored)};
}
EnsureRequirements::GCArgs EnsureRequirements::prepare(PlanningOwnerAccess &access, bool optimize,
        DistributionPtr required, EnsureRequirementsOptions options) {
    if (options.num_shuffle_partitions <= 0 || options.default_num_shuffle_partitions <= 0)
        throw std::invalid_argument("shuffle partition configurations must be positive");
    auto distribution = access.member(required);
    auto stored = store_options(access, std::move(options));
    return {"org.apache.spark.sql.execution.exchange.EnsureRequirements", {optimize, distribution, std::move(stored)}};
}
EnsureRequirements::EnsureRequirements(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Rule<SparkPlan>(access, std::move(args.name)), fields_(std::make_tuple(std::move(args.fields))) {}
SparkPlan::Children EnsureRequirements::ensure_distribution_and_ordering(
        const SparkPlan::Ptr &parent, const SparkPlan::Children &original_children,
        const std::vector<DistributionPtr> &distributions,
        const std::vector<c::SortOrder::Ordering> &orderings, ShuffleOrigin origin) const {
    auto access = c::CurrentAccess::get();
    if (distributions.size() != original_children.size() || orderings.size() != original_children.size())
        throw c::CatalystInternalError("required child distribution/ordering arity differs from children", parent ? parent->origin() : c::Origin{});
    // Source parent is consumed by the storage-partition join branches. Those
    // concrete partitioning/scan/join modules are not yet present in this PP.
    (void)parent;
    SparkPlan::Children children;
    for (size_t i = 0; i < original_children.size(); ++i) {
        const auto &child = original_children[i];
        const auto &distribution = distributions[i];
        if (!distribution) throw c::CatalystInternalError("null required child distribution", parent ? parent->origin() : c::Origin{});
        // An explicit Exchange already supplies the requested boundary. For
        // computed/inherited Hash properties, disabling reuse restores a fresh
        // ordinary Exchange without altering the correctness proof itself.
        const bool fresh_hash = !options().reuse_hash_partitioning &&
            c::CurrentAccess::get().cast<const c::ClusteredDistribution>(distribution) &&
            child->output_partitioning()->num_partitions() > 1 && contains_hash_partitioning(child->output_partitioning()) &&
            !c::CurrentAccess::get().cast<const ShuffleExchangeExec>(child);
        if (!fresh_hash && child->output_partitioning()->satisfies(*distribution)) {
            // ensureOrdering's only special case is KeyGrouped/BatchScan.
            children.push_back(child);
        } else if (auto broadcast = c::CurrentAccess::get().cast<const c::BroadcastDistribution>(distribution)) {
            children.push_back(c::NodeFactory<BroadcastExchangeExec>::make(access, broadcast->mode(), child));
        } else {
            const auto count = distribution->required_num_partitions().value_or(options().num_shuffle_partitions);
            children.push_back(c::NodeFactory<ShuffleExchangeExec>::make(access, distribution->create_partitioning(count), child, origin));
        }
    }
    std::vector<size_t> clustered;
    for (size_t i = 0; i < distributions.size(); ++i)
        if (c::CurrentAccess::get().cast<const c::ClusteredDistribution>(distributions[i])) clustered.push_back(i);
    const bool prefer_single = std::all_of(clustered.begin(), clustered.end(), [&](size_t i) {
        if (!c::CurrentAccess::get().cast<const c::SinglePartition>(children[i]->output_partitioning())) return false;
        auto logical = children[i]->logical_link();
        return !logical || logical->stats(options().statistics).size_in_bytes <= options().max_single_partition_bytes;
    });
    if (clustered.size() > 1 && !prefer_single) {
        std::vector<c::ShuffleSpecPtr> specs(children.size());
        for (auto i : clustered)
            specs[i] = children[i]->output_partitioning()->create_shuffle_spec(
                *c::CurrentAccess::get().cast<const c::ClusteredDistribution>(distributions[i]), options().shuffle_spec);
        const bool consider_min = std::all_of(clustered.begin(), clustered.end(), [&](size_t i) {
            return !specs[i]->can_create_partitioning() || bool(c::CurrentAccess::get().cast<const ShuffleExchangeLike>(children[i]));
        });
        std::vector<size_t> candidates;
        for (auto i : clustered)
            if (specs[i]->can_create_partitioning() &&
                (!consider_min || children[i]->output_partitioning()->num_partitions() >= options().default_num_shuffle_partitions))
                candidates.push_back(i);
        std::vector<size_t> without_shuffle;
        for (auto i : candidates)
            if (!c::CurrentAccess::get().cast<const ShuffleExchangeLike>(children[i])) without_shuffle.push_back(i);
        if (!without_shuffle.empty()) candidates = std::move(without_shuffle);
        c::ShuffleSpecPtr best;
        for (auto i : candidates)
            if (!best || specs[i]->num_partitions() > best->num_partitions()) best = specs[i];
        for (auto i : clustered) {
            if (best && best->is_compatible_with(*specs[i])) continue;
            const auto distribution = c::CurrentAccess::get().cast<const c::ClusteredDistribution>(distributions[i]);
            const auto partitioning = best ? best->create_partitioning(distribution->clustering()) :
                distribution->create_partitioning(distribution->required_num_partitions().value_or(options().num_shuffle_partitions));
            if (auto shuffle = c::CurrentAccess::get().cast<const ShuffleExchangeExec>(children[i]))
                children[i] = c::NodeFactory<ShuffleExchangeExec>::make(access, partitioning, shuffle->child(),
                    shuffle->shuffle_origin(), shuffle->advisory_partition_size());
            else children[i] = c::NodeFactory<ShuffleExchangeExec>::make(access, partitioning, children[i]);
        }
    }
    for (size_t i = 0; i < children.size(); ++i)
        if (!c::SortOrder::ordering_satisfies(children[i]->output_ordering(), orderings[i]))
            children[i] = c::NodeFactory<SortExec>::make(access, orderings[i], false, children[i]);
    return children;
}
namespace {
using KeyPair = std::pair<SparkPlan::Expressions, SparkPlan::Expressions>;
using MaybeKeys = std::optional<KeyPair>;
MaybeKeys reorder(const SparkPlan::Expressions &left, const SparkPlan::Expressions &right,
                  const SparkPlan::Expressions &expected, const SparkPlan::Expressions &current) {
    if (expected.size() != current.size()) return {};
    bool matched = true;
    for (size_t i = 0; i < current.size(); ++i) matched = matched && expected[i]->semantic_equals(*current[i]);
    if (matched) return KeyPair{left, right};
    std::unordered_map<c::Expression::Ptr, std::set<size_t>, c::ExpressionHash, c::StructuralExpressionEquals> positions;
    for (size_t i = 0; i < current.size(); ++i) positions[current[i]->canonicalized()].insert(i);
    KeyPair result;
    for (const auto &key : expected) {
        auto found = positions.find(key->canonicalized());
        if (found == positions.end() || found->second.empty()) return {};
        const auto index = *found->second.begin(); found->second.erase(found->second.begin());
        result.first.push_back(left.at(index)); result.second.push_back(right.at(index));
    }
    return result;
}
MaybeKeys reorder_recursively(const SparkPlan::Expressions &left, const SparkPlan::Expressions &right,
                              const c::PartitioningPtr &left_partitioning, const c::PartitioningPtr &right_partitioning) {
    if (auto hash = c::CurrentAccess::get().cast<const c::HashPartitioning>(left_partitioning)) {
        if (auto result = reorder(left, right, hash->expressions(), left)) return result;
        return reorder_recursively(left, right, {}, right_partitioning);
    }
    if (auto hash = c::CurrentAccess::get().cast<const c::HashPartitioning>(right_partitioning)) {
        if (auto result = reorder(left, right, hash->expressions(), right)) return result;
        return reorder_recursively(left, right, left_partitioning, {});
    }
    // Source KeyGrouped cases remain dependent on the V2 partitioning module.
    if (auto collection = c::CurrentAccess::get().cast<const c::PartitioningCollection>(left_partitioning)) {
        for (const auto &partitioning : collection->partitionings())
            if (auto result = reorder_recursively(left, right, partitioning, right_partitioning)) return result;
        return reorder_recursively(left, right, {}, right_partitioning);
    }
    if (auto collection = c::CurrentAccess::get().cast<const c::PartitioningCollection>(right_partitioning)) {
        for (const auto &partitioning : collection->partitionings())
            if (auto result = reorder_recursively(left, right, left_partitioning, partitioning)) return result;
    }
    return {};
}
KeyPair reorder_join_keys(const joins::BaseJoinExec &join) {
    const auto deterministic = [](const SparkPlan::Expressions &keys) {
        return std::all_of(keys.begin(), keys.end(), [](const auto &key) { return key->deterministic(); });
    };
    if (deterministic(join.left_keys()) && deterministic(join.right_keys()))
        if (auto result = reorder_recursively(join.left_keys(), join.right_keys(), join.left()->output_partitioning(), join.right()->output_partitioning())) return *result;
    return {join.left_keys(), join.right_keys()};
}
bool has_semantic_equal_partitioning(const c::HashPartitioning &upper, const c::PartitioningPtr &partitioning) {
    if (auto hash = c::CurrentAccess::get().cast<const c::HashPartitioning>(partitioning))
        return upper.semantic_equals(*hash);
    if (auto collection = c::CurrentAccess::get().cast<const c::PartitioningCollection>(partitioning))
        for (const auto &lower : collection->partitionings())
            if (has_semantic_equal_partitioning(upper, lower)) return true;
    return false;
}
}
SparkPlan::Ptr EnsureRequirements::reorder_join_predicates(const SparkPlan::Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    if (auto join = c::CurrentAccess::get().cast<const joins::ShuffledHashJoinExec>(plan)) {
        auto keys = reorder_join_keys(*join);
        return c::NodeFactory<joins::ShuffledHashJoinExec>::make(access, keys.first, keys.second, join->join_type(), join->build_side(),
            join->condition(), join->left(), join->right(), join->is_skew_join(), join->require_all_cluster_keys_for_distribution());
    }
    if (auto join = c::CurrentAccess::get().cast<const joins::SortMergeJoinExec>(plan)) {
        auto keys = reorder_join_keys(*join);
        return c::NodeFactory<joins::SortMergeJoinExec>::make(access, keys.first, keys.second, join->join_type(),
            join->condition(), join->left(), join->right(), join->is_skew_join(), join->require_all_cluster_keys_for_distribution());
    }
    return plan;
}
SparkPlan::Ptr EnsureRequirements::apply(const SparkPlan::Ptr &plan) const {
    if (!plan) throw std::invalid_argument("EnsureRequirements requires a physical plan");
    auto prepared = plan->transform_up([&](const SparkPlan::Ptr &node) -> std::optional<SparkPlan::Ptr> {
        if (auto shuffle = c::CurrentAccess::get().cast<const ShuffleExchangeExec>(node)) {
            auto hash = c::CurrentAccess::get().cast<const c::HashPartitioning>(shuffle->output_partitioning());
            if (hash && optimize_out_repartition() && (shuffle->shuffle_origin() == ShuffleOrigin::REPARTITION_BY_COL ||
                shuffle->shuffle_origin() == ShuffleOrigin::REPARTITION_BY_NUM)) {
                if (has_semantic_equal_partitioning(*hash, shuffle->child()->output_partitioning())) return shuffle->child();
                return node; // source first case does not run the general preparation again
            }
        }
        const auto reordered = reorder_join_predicates(node);
        auto children = reordered->children();
        SparkPlan::Children local_children(children.begin(), children.end());
        return reordered->with_new_children(ensure_distribution_and_ordering(reordered, local_children,
            reordered->required_child_distribution(), reordered->required_child_ordering(), ShuffleOrigin::ENSURE_REQUIREMENTS));
    });
    if (!required_distribution()) return prepared;
    const auto origin = required_distribution()->required_num_partitions() ?
        ShuffleOrigin::REPARTITION_BY_NUM : ShuffleOrigin::REPARTITION_BY_COL;
    return ensure_distribution_and_ordering({}, {prepared}, {required_distribution()}, {{}}, origin).at(0);
}
} // namespace lemo::execution::exchange
