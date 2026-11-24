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
#include "cspark/catalyst/planning/patterns.hpp"
#include <functional>
namespace cspark::catalyst {
class BuildSide final {
public:
    enum class Kind { Left, Right };
    explicit constexpr BuildSide(Kind kind) : kind_(kind) {}
    bool operator==(BuildSide other) const { return kind_ == other.kind_; }
    std::string to_string() const { return kind_ == Kind::Left ? "BuildLeft" : "BuildRight"; }
private: Kind kind_;
};
inline constexpr BuildSide BuildLeft{BuildSide::Kind::Left};
inline constexpr BuildSide BuildRight{BuildSide::Kind::Right};
struct JoinSelectionOptions {
    int64_t auto_broadcast_join_threshold = 10 * 1024 * 1024;
    std::optional<int64_t> adaptive_auto_broadcast_join_threshold;
    int32_t num_shuffle_partitions = 200;
    int32_t shuffle_hash_join_factor = 3;
    bool prefer_sort_merge_join = true;
    bool optimize_null_aware_anti_join = true;
    StatisticsOptions statistics;
    // Source internal testing-only switch. No production CLI/config is added.
    bool testing = false;
    std::string force_apply_shuffled_hash_join = "false";
};

class JoinSelectionOptionsStored {
    using LocalValues = std::tuple<int64_t, std::optional<int64_t>, int32_t, int32_t, bool, bool, StatisticsOptions, bool, std::string>;
    using Values = typename FieldCodec<LocalValues>::Stored;
    friend struct FieldCodec<JoinSelectionOptions>;
    friend struct FieldRead<JoinSelectionOptionsStored>;
    explicit JoinSelectionOptionsStored(Values &&values) noexcept : fields_(std::tuple<Values>(std::move(values))) {}
public:
    JoinSelectionOptionsStored(JoinSelectionOptionsStored &&) noexcept = default;
    JoinSelectionOptionsStored(const JoinSelectionOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<decltype(fields_)>::pin_into(access, fields_); }
private:
    PlanningFields<Values> fields_;
};
template<> struct PlanningFieldTraits<JoinSelectionOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const JoinSelectionOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const JoinSelectionOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<JoinSelectionOptions> {
    using Stored = JoinSelectionOptionsStored;
    static Stored store(PlanningOwnerAccess &access, const JoinSelectionOptions &value) {
        return Stored(FieldCodec<Stored::LocalValues>::store(access,
            Stored::LocalValues(value.auto_broadcast_join_threshold, value.adaptive_auto_broadcast_join_threshold, value.num_shuffle_partitions, value.shuffle_hash_join_factor, value.prefer_sort_merge_join, value.optimize_null_aware_anti_join, value.statistics, value.testing, value.force_apply_shuffled_hash_join)));
    }
};
template<> struct FieldRead<JoinSelectionOptionsStored> {
    using Local = JoinSelectionOptions;
    static Local read(PlanningOwnerAccess &access, const JoinSelectionOptionsStored &value) {
        value.pin_into(access);
        auto values = FieldRead<JoinSelectionOptionsStored::Values>::read(access, value.fields_.get<0>());
        return Local{std::move(std::get<0>(values)), std::move(std::get<1>(values)), std::move(std::get<2>(values)), std::move(std::get<3>(values)), std::move(std::get<4>(values)), std::move(std::get<5>(values)), std::move(std::get<6>(values)), std::move(std::get<7>(values)), std::move(std::get<8>(values))};
    }
};
struct JoinSelectionHelper {
    using HashKeySupport = PlanningClosure<bool(const Expression::Ptr &)>;
    static std::optional<BuildSide> get_broadcast_build_side(const Join &, bool hint_only, const JoinSelectionOptions &);
    static std::optional<BuildSide> get_shuffle_hash_join_build_side(const Join &, bool hint_only, const JoinSelectionOptions &);
    static std::optional<BuildSide> get_broadcast_nested_loop_join_build_side(const JoinHint &, const JoinType::Ptr &);
    static BuildSide get_smaller_side(const LogicalPlan &, const LogicalPlan &, const StatisticsOptions & = {});
    static bool can_broadcast_by_size(const LogicalPlan &, const JoinSelectionOptions &);
    static bool can_build_broadcast_left(const JoinType::Ptr &);
    static bool can_build_broadcast_right(const JoinType::Ptr &);
    static bool can_build_shuffled_hash_join_left(const JoinType::Ptr &);
    static bool can_build_shuffled_hash_join_right(const JoinType::Ptr &);
    static bool can_prune_left(const JoinType::Ptr &);
    static bool can_prune_right(const JoinType::Ptr &);
    static bool can_plan_as_broadcast_hash_join(const Join &, const JoinSelectionOptions &,
        const ExtractEquiJoinKeys::DefaultLiteralFactory &, const HashKeySupport &);
    static bool hint_to_broadcast_left(const JoinHint &);
    static bool hint_to_broadcast_right(const JoinHint &);
    static bool hint_to_not_broadcast_left(const JoinHint &);
    static bool hint_to_not_broadcast_right(const JoinHint &);
    static bool hint_to_shuffle_hash_join_left(const JoinHint &);
    static bool hint_to_shuffle_hash_join_right(const JoinHint &);
    static bool hint_to_prefer_shuffle_hash_join_left(const JoinHint &);
    static bool hint_to_prefer_shuffle_hash_join_right(const JoinHint &);
    static bool hint_to_prefer_shuffle_hash_join(const JoinHint &);
    static bool hint_to_shuffle_hash_join(const JoinHint &);
    static bool hint_to_sort_merge_join(const JoinHint &);
    static bool hint_to_shuffle_replicate_nl(const JoinHint &);
    static bool hint_to_not_broadcast_and_replicate(const JoinHint &);
    static bool hint_to_not_broadcast_and_replicate_left(const JoinHint &);
    static bool hint_to_not_broadcast_and_replicate_right(const JoinHint &);
protected:
    static bool hash_join_supported(const Expression::Children &, const Expression::Children &, const HashKeySupport &);
private:
    static std::optional<BuildSide> get_build_side(bool, bool, const LogicalPlan &, const LogicalPlan &, const StatisticsOptions &);
    static bool can_build_local_hash_map_by_size(const LogicalPlan &, const JoinSelectionOptions &);
    static bool much_smaller(const LogicalPlan &, const LogicalPlan &, const JoinSelectionOptions &);
    static bool force_apply_shuffled_hash_join(const JoinSelectionOptions &);
};
} // namespace cspark::catalyst
