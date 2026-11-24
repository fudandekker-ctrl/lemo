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
#pragma once
#include "cspark/catalyst/expressions/expression.hpp"
#include <any>
#include <set>

namespace cspark::catalyst {
// Spark's sealed strategy case objects have no payload. A closed value type
// preserves their identity without allocating singleton objects in C++.
class JoinStrategyHint final {
public:
    enum class Kind { Broadcast, ShuffleMerge, ShuffleHash, ShuffleReplicateNL,
        NoBroadcastHash, PreferShuffleHash, NoBroadcastAndReplication };
    explicit constexpr JoinStrategyHint(Kind kind) : kind_(kind) {}
    std::string display_name() const;
    std::set<std::string> hint_aliases() const;
    std::string to_string() const { return display_name(); }
    bool operator==(JoinStrategyHint other) const { return kind_ == other.kind_; }
    bool operator!=(JoinStrategyHint other) const { return !(*this == other); }
    static const std::vector<JoinStrategyHint> &strategies();
private:
    Kind kind_;
};
inline constexpr JoinStrategyHint BROADCAST{JoinStrategyHint::Kind::Broadcast};
inline constexpr JoinStrategyHint SHUFFLE_MERGE{JoinStrategyHint::Kind::ShuffleMerge};
inline constexpr JoinStrategyHint SHUFFLE_HASH{JoinStrategyHint::Kind::ShuffleHash};
inline constexpr JoinStrategyHint SHUFFLE_REPLICATE_NL{JoinStrategyHint::Kind::ShuffleReplicateNL};
inline constexpr JoinStrategyHint NO_BROADCAST_HASH{JoinStrategyHint::Kind::NoBroadcastHash};
inline constexpr JoinStrategyHint PREFER_SHUFFLE_HASH{JoinStrategyHint::Kind::PreferShuffleHash};
inline constexpr JoinStrategyHint NO_BROADCAST_AND_REPLICATION{JoinStrategyHint::Kind::NoBroadcastAndReplication};
class HintErrorHandler;
struct HintInfo {
    std::optional<JoinStrategyHint> strategy;
    HintInfo merge(const HintInfo &other, const HintErrorHandler &handler) const;
    std::string to_string() const { return strategy ? "(strategy=" + strategy->to_string() + ')' : "none"; }
    bool operator==(const HintInfo &other) const { return strategy == other.strategy; }
    bool operator!=(const HintInfo &other) const { return !(*this == other); }
};
struct JoinHint {
    std::optional<HintInfo> left_hint, right_hint;
    bool is_empty() const { return !left_hint && !right_hint; }
    std::string to_string() const;
    bool operator==(const JoinHint &other) const { return left_hint == other.left_hint && right_hint == other.right_hint; }
    static const JoinHint NONE;
};
class HintErrorHandler : public execution::PlanningHeapObject {
protected:
    explicit HintErrorHandler(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~HintErrorHandler() = default;
    virtual void hint_not_recognized(const std::string &name, const std::vector<Expression::Ptr> &parameters) const = 0;
    // Scala Seq[Any] is type-erased diagnostic metadata, never a row codec.
    virtual void hint_relations_not_found(const std::string &name, const std::vector<std::any> &parameters,
        const std::set<std::vector<std::string>> &invalid_relations) const = 0;
    virtual void join_not_found_for_join_hint(const HintInfo &hint) const = 0;
    virtual void join_hint_not_supported(const HintInfo &hint, const std::string &reason) const = 0;
    virtual void hint_overridden(const HintInfo &hint) const = 0;
};
class AggregateHint : public execution::PlanningHeapObject {
protected:
    explicit AggregateHint(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~AggregateHint() = 0;
};
inline AggregateHint::~AggregateHint() = default;
class WindowHint : public execution::PlanningHeapObject {
protected:
    explicit WindowHint(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~WindowHint() = 0;
};
inline WindowHint::~WindowHint() = default;
class SortHint : public execution::PlanningHeapObject {
protected:
    explicit SortHint(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~SortHint() = 0;
};
inline SortHint::~SortHint() = default;
} // namespace cspark::catalyst
