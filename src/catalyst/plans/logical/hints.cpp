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
#include "cspark/catalyst/plans/logical/hints.hpp"

namespace cspark::catalyst {
std::string JoinStrategyHint::display_name() const {
    switch (kind_) {
    case Kind::Broadcast: return "broadcast";
    case Kind::ShuffleMerge: return "merge";
    case Kind::ShuffleHash: return "shuffle_hash";
    case Kind::ShuffleReplicateNL: return "shuffle_replicate_nl";
    case Kind::NoBroadcastHash: return "no_broadcast_hash";
    case Kind::PreferShuffleHash: return "prefer_shuffle_hash";
    case Kind::NoBroadcastAndReplication: return "no_broadcast_and_replication";
    }
    throw std::invalid_argument("invalid join strategy hint");
}
std::set<std::string> JoinStrategyHint::hint_aliases() const {
    switch (kind_) {
    case Kind::Broadcast: return {"BROADCAST", "BROADCASTJOIN", "MAPJOIN"};
    case Kind::ShuffleMerge: return {"SHUFFLE_MERGE", "MERGE", "MERGEJOIN"};
    case Kind::ShuffleHash: return {"SHUFFLE_HASH"};
    case Kind::ShuffleReplicateNL: return {"SHUFFLE_REPLICATE_NL"};
    case Kind::NoBroadcastHash:
    case Kind::PreferShuffleHash:
    case Kind::NoBroadcastAndReplication: return {};
    }
    throw std::invalid_argument("invalid join strategy hint");
}
const std::vector<JoinStrategyHint> &JoinStrategyHint::strategies() {
    // Membership only. Priority selection belongs to the physical planner;
    // neither this source set nor HintInfo.merge chooses cross-side strategy.
    static const std::vector<JoinStrategyHint> strategies{BROADCAST, SHUFFLE_MERGE, SHUFFLE_HASH, SHUFFLE_REPLICATE_NL};
    return strategies;
}
HintInfo HintInfo::merge(const HintInfo &other, const HintErrorHandler &handler) const {
    if (strategy && other.strategy && *strategy != *other.strategy) handler.hint_overridden(other);
    return HintInfo{strategy ? strategy : other.strategy};
}
std::string JoinHint::to_string() const {
    auto result = left_hint ? "leftHint=" + left_hint->to_string() : std::string{};
    if (right_hint) {
        if (left_hint) result += ", ";
        result += "rightHint=" + right_hint->to_string();
    }
    return result;
}
const JoinHint JoinHint::NONE{};
} // namespace cspark::catalyst
