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
#include "lemo/catalyst/optimizer/join_selection_helper.hpp"
#include <limits>
#include <iostream>
namespace lemo::catalyst {
namespace {
bool hint_is(const std::optional<HintInfo> &hint, JoinStrategyHint strategy) { return hint && hint->strategy && *hint->strategy == strategy; }
int64_t long_product(int64_t a, int32_t b) {
    const auto product = static_cast<uint64_t>(a) * static_cast<uint64_t>(static_cast<int64_t>(b));
    if (product <= static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) return static_cast<int64_t>(product);
    return static_cast<int64_t>(product - (uint64_t(1) << 63)) + std::numeric_limits<int64_t>::min();
}
}
bool JoinSelectionHelper::hint_to_broadcast_left(const JoinHint &hint) { return hint_is(hint.left_hint, BROADCAST); }
bool JoinSelectionHelper::hint_to_broadcast_right(const JoinHint &hint) { return hint_is(hint.right_hint, BROADCAST); }
bool JoinSelectionHelper::hint_to_shuffle_hash_join_left(const JoinHint &hint) { return hint_is(hint.left_hint, SHUFFLE_HASH); }
bool JoinSelectionHelper::hint_to_shuffle_hash_join_right(const JoinHint &hint) { return hint_is(hint.right_hint, SHUFFLE_HASH); }
bool JoinSelectionHelper::hint_to_prefer_shuffle_hash_join_left(const JoinHint &hint) { return hint_is(hint.left_hint, PREFER_SHUFFLE_HASH); }
bool JoinSelectionHelper::hint_to_prefer_shuffle_hash_join_right(const JoinHint &hint) { return hint_is(hint.right_hint, PREFER_SHUFFLE_HASH); }
bool JoinSelectionHelper::hint_to_not_broadcast_and_replicate_left(const JoinHint &hint) { return hint_is(hint.left_hint, NO_BROADCAST_AND_REPLICATION); }
bool JoinSelectionHelper::hint_to_not_broadcast_and_replicate_right(const JoinHint &hint) { return hint_is(hint.right_hint, NO_BROADCAST_AND_REPLICATION); }
bool JoinSelectionHelper::hint_to_not_broadcast_left(const JoinHint &hint) { return hint_is(hint.left_hint, NO_BROADCAST_HASH) || hint_is(hint.left_hint, NO_BROADCAST_AND_REPLICATION); }
bool JoinSelectionHelper::hint_to_not_broadcast_right(const JoinHint &hint) { return hint_is(hint.right_hint, NO_BROADCAST_HASH) || hint_is(hint.right_hint, NO_BROADCAST_AND_REPLICATION); }
bool JoinSelectionHelper::hint_to_prefer_shuffle_hash_join(const JoinHint &hint) { return hint_to_prefer_shuffle_hash_join_left(hint) || hint_to_prefer_shuffle_hash_join_right(hint); }
bool JoinSelectionHelper::hint_to_shuffle_hash_join(const JoinHint &hint) { return hint_to_shuffle_hash_join_left(hint) || hint_to_shuffle_hash_join_right(hint); }
bool JoinSelectionHelper::hint_to_not_broadcast_and_replicate(const JoinHint &hint) { return hint_to_not_broadcast_and_replicate_left(hint) || hint_to_not_broadcast_and_replicate_right(hint); }
bool JoinSelectionHelper::hint_to_sort_merge_join(const JoinHint &hint) { return hint_is(hint.left_hint, SHUFFLE_MERGE) || hint_is(hint.right_hint, SHUFFLE_MERGE); }
bool JoinSelectionHelper::hint_to_shuffle_replicate_nl(const JoinHint &hint) { return hint_is(hint.left_hint, SHUFFLE_REPLICATE_NL) || hint_is(hint.right_hint, SHUFFLE_REPLICATE_NL); }
bool JoinSelectionHelper::can_build_broadcast_left(const JoinType::Ptr &t) {
    const auto *type = t ? &*t : nullptr;
    return dynamic_cast<const InnerLike *>(type) || dynamic_cast<const RightOuter *>(type);
}
bool JoinSelectionHelper::can_build_broadcast_right(const JoinType::Ptr &t) {
    const auto *type = t ? &*t : nullptr;
    return dynamic_cast<const InnerLike *>(type) || dynamic_cast<const LeftOuter *>(type) || dynamic_cast<const LeftSingle *>(type) || bool(LeftExistence::unapply(t));
}
bool JoinSelectionHelper::can_build_shuffled_hash_join_left(const JoinType::Ptr &t) {
    const auto *type = t ? &*t : nullptr;
    return dynamic_cast<const InnerLike *>(type) || dynamic_cast<const LeftOuter *>(type) || dynamic_cast<const RightOuter *>(type) || dynamic_cast<const FullOuter *>(type);
}
bool JoinSelectionHelper::can_build_shuffled_hash_join_right(const JoinType::Ptr &t) {
    return can_build_shuffled_hash_join_left(t) || dynamic_cast<const LeftSingle *>(t ? &*t : nullptr) || bool(LeftExistence::unapply(t));
}
bool JoinSelectionHelper::can_prune_left(const JoinType::Ptr &t) {
    const auto *type = t ? &*t : nullptr;
    return dynamic_cast<const Inner *>(type) || dynamic_cast<const LeftSemi *>(type) || dynamic_cast<const RightOuter *>(type);
}
bool JoinSelectionHelper::can_prune_right(const JoinType::Ptr &t) {
    const auto *type = t ? &*t : nullptr;
    return dynamic_cast<const Inner *>(type) || dynamic_cast<const LeftSemi *>(type) || dynamic_cast<const LeftOuter *>(type);
}
BuildSide JoinSelectionHelper::get_smaller_side(const LogicalPlan &left, const LogicalPlan &right, const StatisticsOptions &options) {
    const auto right_size = right.stats(options).size_in_bytes;
    const auto left_size = left.stats(options).size_in_bytes;
    return right_size <= left_size ? BuildRight : BuildLeft;
}
std::optional<BuildSide> JoinSelectionHelper::get_build_side(bool left, bool right, const LogicalPlan &l, const LogicalPlan &r, const StatisticsOptions &options) {
    if (left && right) return get_smaller_side(l,r,options);
    if (left) return BuildLeft;
    if (right) return BuildRight;
    return {};
}
bool JoinSelectionHelper::can_broadcast_by_size(const LogicalPlan &plan, const JoinSelectionOptions &options) {
    const auto threshold = plan.stats(options.statistics).is_runtime ? options.adaptive_auto_broadcast_join_threshold.value_or(options.auto_broadcast_join_threshold) : options.auto_broadcast_join_threshold;
    return plan.stats(options.statistics).size_in_bytes >= 0 && plan.stats(options.statistics).size_in_bytes <= threshold;
}
bool JoinSelectionHelper::can_build_local_hash_map_by_size(const LogicalPlan &plan, const JoinSelectionOptions &options) {
    // Scala Long * Int wraps before comparison with BigInt; do not widen the
    // product into a different selection policy or invoke C++ signed overflow.
    return plan.stats(options.statistics).size_in_bytes < long_product(options.auto_broadcast_join_threshold,options.num_shuffle_partitions);
}
bool JoinSelectionHelper::much_smaller(const LogicalPlan &a, const LogicalPlan &b, const JoinSelectionOptions &options) {
    const BigInt scaled = a.stats(options.statistics).size_in_bytes * options.shuffle_hash_join_factor;
    const auto other = b.stats(options.statistics).size_in_bytes;
    return scaled <= other;
}
bool JoinSelectionHelper::force_apply_shuffled_hash_join(const JoinSelectionOptions &options) { return options.testing && options.force_apply_shuffled_hash_join == "true"; }
std::optional<BuildSide> JoinSelectionHelper::get_broadcast_build_side(const Join &join, bool hint_only, const JoinSelectionOptions &options) {
    const bool l = hint_only ? hint_to_broadcast_left(join.hint()) : can_broadcast_by_size(*join.left(),options) && !hint_to_not_broadcast_left(join.hint());
    const bool r = hint_only ? hint_to_broadcast_right(join.hint()) : can_broadcast_by_size(*join.right(),options) && !hint_to_not_broadcast_right(join.hint());
    return get_build_side(can_build_broadcast_left(join.join_type()) && l, can_build_broadcast_right(join.join_type()) && r, *join.left(),*join.right(),options.statistics);
}
std::optional<BuildSide> JoinSelectionHelper::get_shuffle_hash_join_build_side(const Join &join, bool hint_only, const JoinSelectionOptions &options) {
    const bool l = hint_only ? hint_to_shuffle_hash_join_left(join.hint()) :
        hint_to_prefer_shuffle_hash_join_left(join.hint()) || (!options.prefer_sort_merge_join && can_build_local_hash_map_by_size(*join.left(),options) && much_smaller(*join.left(),*join.right(),options)) || force_apply_shuffled_hash_join(options);
    const bool r = hint_only ? hint_to_shuffle_hash_join_right(join.hint()) :
        hint_to_prefer_shuffle_hash_join_right(join.hint()) || (!options.prefer_sort_merge_join && can_build_local_hash_map_by_size(*join.right(),options) && much_smaller(*join.right(),*join.left(),options)) || force_apply_shuffled_hash_join(options);
    return get_build_side(can_build_shuffled_hash_join_left(join.join_type()) && l,can_build_shuffled_hash_join_right(join.join_type()) && r,*join.left(),*join.right(),options.statistics);
}
std::optional<BuildSide> JoinSelectionHelper::get_broadcast_nested_loop_join_build_side(const JoinHint &hint, const JoinType::Ptr &type) {
    if (hint_to_not_broadcast_and_replicate_left(hint) || dynamic_cast<const LeftSingle *>(type ? &*type : nullptr)) return BuildRight;
    if (hint_to_not_broadcast_and_replicate_right(hint)) return BuildLeft;
    return {};
}
bool JoinSelectionHelper::hash_join_supported(const Expression::Children &left, const Expression::Children &right, const HashKeySupport &support) {
    bool result = true;
    for (const auto &keys : {left,right}) for (const auto &key : keys) {
        if (!support) throw std::logic_error("native hash/equality support provider is required");
        if (result && !support(key)) result = false;
    }
    if (!result) {
        // Source forall short-circuits; only its failure forces a second,
        // complete filterNot traversal to collect diagnostics. Native type
        // qualification replaces UnsafeRow binary-layout inspection.
        std::string unsupported;
        for (const auto &keys : {left,right}) for (const auto &key : keys) {
            if (!support(key)) {
                if (!unsupported.empty()) unsupported += ", ";
                unsupported += key->simple_string() + " due to DataType: " + key->data_type().ToString();
            }
        }
        std::clog << "Hash based joins are not supported due to joining on keys that don't support binary equality. "
            << "Keys not supporting hash joins: " << unsupported << '\n';
    }
    return result;
}
bool JoinSelectionHelper::can_plan_as_broadcast_hash_join(const Join &join, const JoinSelectionOptions &options,
    const ExtractEquiJoinKeys::DefaultLiteralFactory &defaults, const HashKeySupport &support) {
    if (const auto extracted = ExtractEquiJoinKeys::unapply(join,defaults)) {
        const bool hash_support = hash_join_supported(extracted->left_keys,extracted->right_keys,support);
        const bool no_shuffle_planned = !hash_support || !get_shuffle_hash_join_build_side(join,true,options);
        return bool(get_broadcast_build_side(join,true,options)) || (no_shuffle_planned && bool(get_broadcast_build_side(join,false,options)));
    }
    return bool(ExtractSingleColumnNullAwareAntiJoin::unapply(join,options.optimize_null_aware_anti_join));
}
} // namespace lemo::catalyst
