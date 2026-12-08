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

// C++ adaptation of Spark 4.0.1 OptimizeShuffleWithLocalRead.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/adaptive/aqe_shuffle_read_rule.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
namespace lemo::execution::adaptive {
class OptimizeShuffleWithLocalRead final : public AQEShuffleReadRule {
    struct GCArgs { std::string name; };
    friend struct catalyst::NodeFactory<OptimizeShuffleWithLocalRead>;
    static GCArgs prepare(PlanningOwnerAccess &) {
        return {"org.apache.spark.sql.execution.adaptive.OptimizeShuffleWithLocalRead"};
    }
public:
    OptimizeShuffleWithLocalRead(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AQEShuffleReadRule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
    bool can_use_local_shuffle_read(const Ptr &) const;
    static Ptr probe_shuffle_input(const Ptr &);
protected:
    std::vector<exchange::ShuffleOrigin> supported_shuffle_origins() const override;
    bool is_supported(PlanningBorrow<const exchange::ShuffleExchangeLike>) const override;
private:
    Ptr create_probe_side_local_read(const Ptr &) const;
    PlanningBorrow<const AQEShuffleReadExec> create_local_read(const Ptr &) const;
    static PartitionSpecs get_partition_specs(PlanningBorrow<const ShuffleQueryStageExec>, std::optional<int32_t>);
    static std::vector<int32_t> equally_divide(int32_t elements, int32_t buckets);
};
} // namespace lemo::execution::adaptive
