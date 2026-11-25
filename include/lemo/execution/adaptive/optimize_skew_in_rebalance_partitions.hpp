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

// Spark 4.0.1 OptimizeSkewInRebalancePartitions.scala,
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/adaptive/aqe_shuffle_read_rule.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
namespace lemo::execution::adaptive {
class OptimizeSkewInRebalancePartitions final : public AQEShuffleReadRule {
    struct GCArgs { std::string name; };
    friend struct catalyst::NodeFactory<OptimizeSkewInRebalancePartitions>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {"org.apache.spark.sql.execution.adaptive.OptimizeSkewInRebalancePartitions"}; }
public:
    OptimizeSkewInRebalancePartitions(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AQEShuffleReadRule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
protected:
    std::vector<exchange::ShuffleOrigin> supported_shuffle_origins() const override {
        return {exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE, exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_COL};
    }
private:
    Ptr try_optimize_skewed_partitions(PlanningBorrow<const ShuffleQueryStageExec>) const;
    PartitionSpecs optimize_skewed_partitions(PlanningBorrow<const ShuffleQueryStageExec>, int32_t,
        const std::vector<uint64_t> &, int64_t target) const;
};
} // namespace lemo::execution::adaptive
