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
#include <limits>
#include "cspark/catalyst/plans/logical/statistics.hpp"
#include "cspark/catalyst/plans/logical/logical_plan_distinct_keys.hpp"
#include "cspark/catalyst/expressions/constant_evaluation.hpp"

namespace cspark::catalyst {
// Query configuration snapshot at the call boundary, matching RuleExecutor's
// configuration adaptation. A cache hit deliberately ignores a new snapshot.
struct StatisticsOptions {
    bool cbo_enabled = false;
    bool testing = false;
    bool local_relation_row_count_in_tests = false;
    DistinctKeyOptions distinct_keys;
    ConstantEvaluator constant_evaluator;
    int64_t default_size_in_bytes = std::numeric_limits<int64_t>::max();
    // SQLConf.scala:3028-3046; immutable query snapshot, not estimator policy.
    bool histogram_enabled = false;
    int32_t histogram_num_bins = 254;
};

class StatisticsOptionsStored {
    using LocalValues = std::tuple<bool, bool, bool, DistinctKeyOptions, ConstantEvaluator, int64_t, bool, int32_t>;
    using Values = typename FieldCodec<LocalValues>::Stored;
    friend struct FieldCodec<StatisticsOptions>;
    friend struct FieldRead<StatisticsOptionsStored>;
    explicit StatisticsOptionsStored(Values &&values) noexcept : fields_(std::tuple<Values>(std::move(values))) {}
public:
    StatisticsOptionsStored(StatisticsOptionsStored &&) noexcept = default;
    StatisticsOptionsStored(const StatisticsOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<decltype(fields_)>::pin_into(access, fields_); }
private:
    PlanningFields<Values> fields_;
};
template<> struct PlanningFieldTraits<StatisticsOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const StatisticsOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const StatisticsOptionsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<StatisticsOptions> {
    using Stored = StatisticsOptionsStored;
    static Stored store(PlanningOwnerAccess &access, const StatisticsOptions &value) {
        return Stored(FieldCodec<Stored::LocalValues>::store(access,
            Stored::LocalValues(value.cbo_enabled, value.testing, value.local_relation_row_count_in_tests, value.distinct_keys, value.constant_evaluator, value.default_size_in_bytes, value.histogram_enabled, value.histogram_num_bins)));
    }
};
template<> struct FieldRead<StatisticsOptionsStored> {
    using Local = StatisticsOptions;
    static Local read(PlanningOwnerAccess &access, const StatisticsOptionsStored &value) {
        value.pin_into(access);
        auto values = FieldRead<StatisticsOptionsStored::Values>::read(access, value.fields_.get<0>());
        return Local{std::move(std::get<0>(values)), std::move(std::get<1>(values)), std::move(std::get<2>(values)), std::move(std::get<3>(values)), std::move(std::get<4>(values)), std::move(std::get<5>(values)), std::move(std::get<6>(values)), std::move(std::get<7>(values))};
    }
};
template<class PlanType> class BasicStatsPlanVisitor;
template<class PlanType> class SizeInBytesOnlyStatsPlanVisitor;

// Scala's self: LogicalPlan is expressed with the same plan-family CRTP used
// by QueryPlan/AnalysisHelper. Visitor definitions belong to the logical-node
// module; this trait does not provide a substitute estimation policy.
template<class PlanType> class LogicalPlanStats {
public:
    virtual ~LogicalPlanStats() = default;
    virtual Statistics stats(const StatisticsOptions &options) const {
        auto access = CurrentAccess::get();
        auto &slot = fields_.template get<0>();
        if (!slot) {
            const auto &self = static_cast<const PlanType &>(*this);
            auto next = options.cbo_enabled ? BasicStatsPlanVisitor<PlanType>::visit(self, options)
                                            : SizeInBytesOnlyStatsPlanVisitor<PlanType>::visit(self, options);
            auto stored = FieldCodec<Statistics>::store(access, std::move(next));
            if (!slot) slot.emplace(std::move(stored));
        }
        return FieldRead<StatisticsStored>::read(access, *slot);
    }
    virtual void invalidate_stats_cache() const final {
        fields_.template get<0>().reset();
        for (const auto &child : static_cast<const PlanType &>(*this).children()) child->invalidate_stats_cache();
    }
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
protected:
    LogicalPlanStats() noexcept : fields_(std::tuple<std::optional<StatisticsStored>>{}) {}
    std::optional<Statistics> cached_statistics() const {
        auto access = CurrentAccess::get();
        const auto &slot = fields_.template get<0>();
        return slot ? std::optional<Statistics>(FieldRead<StatisticsStored>::read(access, *slot)) : std::nullopt;
    }
private:
    mutable PlanningFields<std::optional<StatisticsStored>> fields_;

};
} // namespace cspark::catalyst
