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
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/logical_plan_stats.hpp"

namespace lemo::execution::exchange {
// Immutable SQLConf values at the rule call boundary, as for other native rules.
// numShufflePartitions may be AQE's initial count; defaultNumShufflePartitions
// remains the configured default. They must not be collapsed into one value.
struct EnsureRequirementsOptions {
    int32_t num_shuffle_partitions = 200;
    int32_t default_num_shuffle_partitions = 200;
    int64_t max_single_partition_bytes = 128LL << 20;
    catalyst::ShuffleSpecOptions shuffle_spec;
    catalyst::StatisticsOptions statistics;
    bool reuse_hash_partitioning = true;
};
// Source rule structure and generic distribution/ordering preparation. The
// KeyGrouped/BatchScan branches require their original node modules, which
// are not yet represented by the current PP.
class EnsureRequirements final : public catalyst::Rule<SparkPlan> {
public:
    using DistributionPtr = PlanningBorrow<const catalyst::Distribution>;
    using StoredOptions = std::tuple<int32_t, int32_t, int64_t, bool,
        typename catalyst::FieldCodec<catalyst::StatisticsOptions>::Stored, bool>;
    static StoredOptions store_options(PlanningOwnerAccess &, EnsureRequirementsOptions);
    static EnsureRequirementsOptions read_options(PlanningOwnerAccess &, const StoredOptions &);
private:
    using Stored = std::tuple<bool, cppgc::Member<const catalyst::Distribution>, StoredOptions>;
    struct GCArgs { std::string name; Stored fields; };
    friend struct catalyst::NodeFactory<EnsureRequirements>;
    static GCArgs prepare(PlanningOwnerAccess &, bool = true, DistributionPtr = {}, EnsureRequirementsOptions = {});
public:
    EnsureRequirements(PlanningOwnerAccess &, GCArgs &&) noexcept;
    SparkPlan::Ptr apply(const SparkPlan::Ptr &) const override;
    // Source case-class parameter, shared with OptimizeSkewedJoin validation.
    DistributionPtr required_distribution() const { return catalyst::CurrentAccess::get().local(std::get<1>(fields_.get<0>())); }
    void Trace(cppgc::Visitor *v) const override { Rule<SparkPlan>::Trace(v); fields_.Trace(v); }
private:
    SparkPlan::Ptr reorder_join_predicates(const SparkPlan::Ptr &) const;
    SparkPlan::Children ensure_distribution_and_ordering(const SparkPlan::Ptr &parent,
        const SparkPlan::Children &, const std::vector<DistributionPtr> &,
        const std::vector<catalyst::SortOrder::Ordering> &, ShuffleOrigin) const;
    bool optimize_out_repartition() const { return std::get<0>(fields_.get<0>()); }
    EnsureRequirementsOptions options() const {
        auto access = catalyst::CurrentAccess::get(); return read_options(access, std::get<2>(fields_.get<0>()));
    }
    catalyst::PlanningFields<Stored> fields_;
};
} // namespace lemo::execution::exchange
