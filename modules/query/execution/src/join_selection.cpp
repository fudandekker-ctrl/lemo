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
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/native_broadcast_join.hpp"
#include "lemo/execution/query_execution_errors.hpp"
#include <cctype>
#include <algorithm>
namespace lemo::execution {
namespace c = catalyst;
JoinSelectionConfig::Stored JoinSelectionConfig::store(PlanningOwnerAccess &access, const JoinSelectionConfig &value) {
    if (value.requested_strategy != RequestedJoinStrategy::Auto && value.requested_strategy != RequestedJoinStrategy::Shuffle &&
            value.requested_strategy != RequestedJoinStrategy::BroadcastRight)
        throw std::invalid_argument("unknown requested Join strategy");
    return {c::FieldCodec<c::JoinSelectionOptions>::store(access, value.join_selection),
        value.broadcast_hash_join.output_partitioning_expand_limit, value.require_all_cluster_keys,
        static_cast<int32_t>(value.requested_strategy), value.non_equi_broadcast_max_rows};
}
JoinSelectionConfig JoinSelectionConfig::read(PlanningOwnerAccess &access, const Stored &stored) {
    return {c::FieldRead<typename c::FieldCodec<c::JoinSelectionOptions>::Stored>::read(access, std::get<0>(stored)),
        {std::get<1>(stored)}, std::get<2>(stored), static_cast<RequestedJoinStrategy>(std::get<3>(stored)), std::get<4>(stored)};
}
void JoinSelection::check_hint_build_side(bool hint_only, const std::optional<c::BuildSide> &side,
        const c::JoinType::Ptr &type, const c::JoinHint &hint, bool broadcast) const {
    if (!hint_only || side) return;
    auto invalid = [&](const c::HintInfo &info, const char *build) {
        // Source evaluates joinType.sql only when a matching invalid hint
        // actually needs a diagnostic. Internal ExistenceJoin has no SQL name.
        auto sql = type->sql();
        std::transform(sql.begin(), sql.end(), sql.begin(), [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
        if (!backend()->hint_error_handler())
            throw std::invalid_argument("JoinSelection requires a hint diagnostic handler for an invalid build-side hint");
        backend()->hint_error_handler()->join_hint_not_supported(info, std::string("build ") + build + " for " + sql + " join");
    };
    if (broadcast) {
        if (hint_to_broadcast_left(hint)) invalid(*hint.left_hint, "left");
        if (hint_to_broadcast_right(hint)) invalid(*hint.right_hint, "right");
    } else {
        if (hint_to_shuffle_hash_join_left(hint)) invalid(*hint.left_hint, "left");
        if (hint_to_shuffle_hash_join_right(hint)) invalid(*hint.right_hint, "right");
    }
}
void JoinSelection::check_hint_non_equi_join(const c::JoinHint &hint) const {
    if (hint_to_shuffle_hash_join(hint) || hint_to_prefer_shuffle_hash_join(hint) || hint_to_sort_merge_join(hint)) {
        if (!backend()->hint_error_handler())
            throw std::invalid_argument("JoinSelection requires a hint diagnostic handler for a non-equi hint");
        backend()->hint_error_handler()->join_hint_not_supported(hint.left_hint ? *hint.left_hint : *hint.right_hint, "no equi-join keys");
    }
}
c::JoinSelectionHelper::HashKeySupport SparkPlannerBackend::broadcast_hash_key_support(
        PlanningOwnerAccess &access, Ptr backend) {
    if (!backend) return {};
    return c::JoinSelectionHelper::HashKeySupport::make(access, std::tuple<Ptr>{backend},
        +[](PlanningOwnerAccess &, const std::tuple<Ptr> &captures, const c::Expression::Ptr &key) {
            return std::get<0>(captures)->broadcast_hash_key_supported(key);
        });
}
JoinSelection::Candidates JoinSelection::apply(const c::LogicalPlan::Ptr &plan) const {
    const auto join = c::CurrentAccess::get().cast<const c::Join>(plan);
    if (!join) return {};
    // Native collaborators are consumed only by the corresponding source
    // branch: ordinary equi SHJ needs no NULL-safe default or sort-order probe.
    auto access = c::CurrentAccess::get();
    const auto provider = backend();
    if (!provider) throw std::invalid_argument("JoinSelection requires its native planning collaborators");
    auto configuration = config();
    const auto defaults = c::ExtractEquiJoinKeys::DefaultLiteralFactory::make(access,
        std::tuple<SparkPlannerBackend::Ptr>{provider},
        +[](PlanningOwnerAccess &, const std::tuple<SparkPlannerBackend::Ptr> &captures, const c::Expression::Ptr &key) {
            return std::get<0>(captures)->default_literal(key);
        });
    configuration.join_selection.statistics.distinct_keys.default_literal = defaults;
    const auto &options = configuration.join_selection;
    const auto &type = join->join_type();
    const auto &hint = join->hint();
    const bool ordered_existence_only = access.cast<const c::ExistenceJoin>(type) &&
        !provider->supports_hash_existence_join();
    const auto &left = join->left(), &right = join->right();
    const auto strategy = configuration.requested_strategy;
    if (strategy == RequestedJoinStrategy::Shuffle && (access.cast<const c::NullableMarkJoin>(type) ||
            access.cast<const c::LeftSingle>(type) || ordered_existence_only))
        throw UnsupportedQueryExecutionPath("requested Shuffle has no qualified implementation for this Join");
    // A nullable mark has a complete candidate-pair predicate, including its
    // correlation-domain guard. Cardinality checks likewise use the complete
    // build until their narrower distributed domains are proven.
    if (access.cast<const c::NullableMarkJoin>(type) ||
            access.cast<const c::LeftSingle>(type))
        return {c::NodeFactory<joins::BroadcastNestedLoopJoinExec>::make(access,
            plan_later(left), plan_later(right), c::BuildRight, type, join->condition())};
    if (const auto keys = c::ExtractEquiJoinKeys::unapply(*join, defaults)) {
        using HashCaptures = std::tuple<SparkPlannerBackend::Ptr>;
        const auto hash_key_support = HashKeySupport::make(access, HashCaptures{provider},
            +[](PlanningOwnerAccess &, const HashCaptures &captures, const c::Expression::Ptr &key) {
                return std::get<0>(captures)->hash_key_supported(key);
            });
        const bool hash_support = hash_join_supported(keys->left_keys, keys->right_keys, hash_key_support);
        const auto broadcast_key_support = SparkPlannerBackend::broadcast_hash_key_support(access, provider);
        const bool broadcast_support = !ordered_existence_only &&
            hash_join_supported(keys->left_keys, keys->right_keys, broadcast_key_support);
        auto broadcast_hash = [&](bool hint_only) -> PhysicalPtr {
            if (!broadcast_support) return {};
            const auto side = get_broadcast_build_side(*join, hint_only, options);
            check_hint_build_side(hint_only, side, type, hint, true);
            if (!side) return {};
            return c::NodeFactory<joins::BroadcastHashJoinExec>::make(access, keys->left_keys, keys->right_keys, type,
                *side, keys->other_condition, plan_later(left), plan_later(right), false, configuration.broadcast_hash_join);
        };
        auto shuffled_hash = [&](bool hint_only) -> PhysicalPtr {
            if (ordered_existence_only || !hash_support) return {};
            const auto side = get_shuffle_hash_join_build_side(*join, hint_only, options);
            check_hint_build_side(hint_only, side, type, hint, false);
            if (!side) return {};
            return c::NodeFactory<joins::ShuffledHashJoinExec>::make(access, keys->left_keys, keys->right_keys, type,
                *side, keys->other_condition, plan_later(left), plan_later(right), false, configuration.require_all_cluster_keys);
        };
        auto sort_merge = [&]() -> PhysicalPtr {
            if (c::CurrentAccess::get().cast<const c::LeftSingle>(type)) return {};
            if ((ordered_existence_only && !hash_support) || !provider->orderable_keys(keys->left_keys)) return {};
            return c::NodeFactory<joins::SortMergeJoinExec>::make(access, keys->left_keys, keys->right_keys, type,
                keys->other_condition, plan_later(left), plan_later(right), false, configuration.require_all_cluster_keys);
        };
        auto cartesian = [&]() -> PhysicalPtr {
            if (!c::CurrentAccess::get().cast<const c::InnerLike>(type) || hint_to_not_broadcast_and_replicate(hint)) return {};
            return c::NodeFactory<joins::CartesianProductExec>::make(access, plan_later(left), plan_later(right), join->condition());
        };
        if (strategy == RequestedJoinStrategy::BroadcastRight) {
            if (!broadcast_support || !can_build_broadcast_right(type))
                throw UnsupportedQueryExecutionPath("requested right broadcast has no qualified implementation for this Join");
            return {c::NodeFactory<joins::BroadcastHashJoinExec>::make(access, keys->left_keys, keys->right_keys, type,
                c::BuildRight, keys->other_condition, plan_later(left), plan_later(right), false, configuration.broadcast_hash_join)};
        }
        if (strategy == RequestedJoinStrategy::Shuffle) {
            const bool build_left = can_build_shuffled_hash_join_left(type);
            const bool build_right = can_build_shuffled_hash_join_right(type);
            if (hash_support && (build_left || build_right)) {
                const auto side = build_left && build_right ? get_smaller_side(*left, *right, options.statistics) :
                    (build_left ? c::BuildLeft : c::BuildRight);
                return {c::NodeFactory<joins::ShuffledHashJoinExec>::make(access, keys->left_keys, keys->right_keys, type,
                    side, keys->other_condition, plan_later(left), plan_later(right), false, configuration.require_all_cluster_keys)};
            }
            if (auto result = sort_merge()) return {result};
            if (auto result = cartesian()) return {result};
            throw UnsupportedQueryExecutionPath("requested Shuffle has no qualified implementation for this Join");
        }
        auto without_hint = [&]() -> PhysicalPtr {
            if (auto result = broadcast_hash(false)) return result;
            if (auto result = shuffled_hash(false)) return result;
            if (auto result = sort_merge()) return result;
            if (auto result = cartesian()) return result;
            const auto required = get_broadcast_nested_loop_join_build_side(hint, type);
            auto side = ordered_existence_only ? c::BuildRight :
                required ? *required : get_smaller_side(*left, *right, options.statistics);
            if (hint.is_empty() && !joins::NativeBroadcastJoinSides(side).supports(type)) {
                // As in the non-equi fallback, stream the preserved outer side.
                // The final fallback has already exhausted size-based selection.
                const auto alternate = side == c::BuildLeft ? c::BuildRight : c::BuildLeft;
                if (joins::NativeBroadcastJoinSides(alternate).supports(type)) side = alternate;
            }
            return c::NodeFactory<joins::BroadcastNestedLoopJoinExec>::make(access, plan_later(left), plan_later(right), side, type, join->condition());
        };
        if (!hint.is_empty()) {
            if (auto result = broadcast_hash(true)) return {result};
            if (hint_to_sort_merge_join(hint)) if (auto result = sort_merge()) return {result};
            if (auto result = shuffled_hash(true)) return {result};
            if (hint_to_shuffle_replicate_nl(hint)) if (auto result = cartesian()) return {result};
        }
        return {without_hint()};
    }
    if (ordered_existence_only)
        return {c::NodeFactory<joins::BroadcastNestedLoopJoinExec>::make(access,
            plan_later(left), plan_later(right), c::BuildRight, type, join->condition())};
    if (const auto keys = c::ExtractSingleColumnNullAwareAntiJoin::unapply(*join, options.optimize_null_aware_anti_join)) {
        if (strategy == RequestedJoinStrategy::Shuffle)
            throw UnsupportedQueryExecutionPath("requested Shuffle cannot preserve null-aware anti Join semantics");
        return {c::NodeFactory<joins::BroadcastHashJoinExec>::make(access, keys->first, keys->second, c::NodeFactory<c::LeftAnti>::make(access),
            c::BuildRight, std::nullopt, plan_later(left), plan_later(right), true, configuration.broadcast_hash_join)};
    }
    check_hint_non_equi_join(hint);
    const auto desired = c::CurrentAccess::get().cast<const c::InnerLike>(type) || c::CurrentAccess::get().cast<const c::FullOuter>(type)
        ? get_smaller_side(*left, *right, options.statistics) : (can_build_broadcast_left(type) ? c::BuildLeft : c::BuildRight);
    const bool capped = access.cast<const c::InnerLike>(type) &&
        configuration.non_equi_broadcast_max_rows != std::numeric_limits<uint64_t>::max();
    const auto within_row_cap = [&](const c::LogicalPlan::Ptr &input) {
        if (!capped) return true;
        const auto count = input->stats(options.statistics).row_count;
        return count && *count >= 0 && *count <= configuration.non_equi_broadcast_max_rows;
    };
    auto broadcast_loop = [&](bool hint_only) -> PhysicalPtr {
        const bool build_left = hint_only ? hint_to_broadcast_left(hint) :
            can_broadcast_by_size(*left, options) && within_row_cap(left) && !hint_to_not_broadcast_and_replicate_left(hint);
        const bool build_right = hint_only ? hint_to_broadcast_right(hint) :
            can_broadcast_by_size(*right, options) && within_row_cap(right) && !hint_to_not_broadcast_and_replicate_right(hint);
        if (!build_left && !build_right) return {};
        const auto side = build_left && build_right ? desired : (build_left ? c::BuildLeft : c::BuildRight);
        // Size alone must not introduce a global matched-build-row dependency.
        // Keep explicit hints and the existing required-side fallback intact.
        if (!hint_only && !provider->supports_outer_build_tracking() &&
                (access.cast<const c::LeftOuter>(type) || access.cast<const c::RightOuter>(type)) &&
                !joins::NativeBroadcastJoinSides(side).supports(type)) return {};
        return c::NodeFactory<joins::BroadcastNestedLoopJoinExec>::make(access, plan_later(left), plan_later(right), side, type, join->condition());
    };
    auto cartesian = [&]() -> PhysicalPtr {
        if (!c::CurrentAccess::get().cast<const c::InnerLike>(type) || hint_to_not_broadcast_and_replicate(hint)) return {};
        return c::NodeFactory<joins::CartesianProductExec>::make(access, plan_later(left), plan_later(right), join->condition());
    };
    if (strategy == RequestedJoinStrategy::BroadcastRight)
        return {c::NodeFactory<joins::BroadcastNestedLoopJoinExec>::make(access,
            plan_later(left), plan_later(right), c::BuildRight, type, join->condition())};
    if (strategy == RequestedJoinStrategy::Shuffle) {
        if (auto result = cartesian()) return {result};
        throw UnsupportedQueryExecutionPath("requested Shuffle requires a qualified non-equi Inner/Cross Join");
    }
    if (!hint.is_empty()) {
        if (auto result = broadcast_loop(true)) return {result};
        if (hint_to_shuffle_replicate_nl(hint)) if (auto result = cartesian()) return {result};
    }
    if (auto result = broadcast_loop(false)) return {result};
    if (auto result = cartesian()) return {result};
    const auto required = get_broadcast_nested_loop_join_build_side(hint, type);
    const auto side = required ? *required : desired;
    return {c::NodeFactory<joins::BroadcastNestedLoopJoinExec>::make(access, plan_later(left), plan_later(right), side, type, join->condition())};
}
} // namespace lemo::execution
