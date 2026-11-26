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

// Spark 4.0.1 CoalesceShufflePartitions.scala, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/adaptive/aqe_shuffle_read_rule.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/query_execution.hpp"
#include <map>
namespace lemo::execution::adaptive {
class CoalesceShufflePartitions final : public AQEShuffleReadRule {
public:
    // Native equivalent of session.sparkContext.defaultParallelism. Required
    // only when the source's lazy config fallback actually selects this path.
    using DefaultParallelism = catalyst::PlanningClosure<int32_t()>;
private:
    using StoredParallelism = catalyst::FieldCodec<DefaultParallelism>::Stored;
    struct GCArgs { std::string name; std::tuple<cppgc::Member<const QueryExecutionSession>, StoredParallelism> fields; };
    friend struct catalyst::NodeFactory<CoalesceShufflePartitions>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, DefaultParallelism = {});
public:
    CoalesceShufflePartitions(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AQEShuffleReadRule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { AQEShuffleReadRule::Trace(visitor); fields_.Trace(visitor); }
    sql::internal::SQLConf::Ptr conf() const override;
    Ptr apply(const Ptr &) const override;
protected:
    std::vector<exchange::ShuffleOrigin> supported_shuffle_origins() const override;
    bool is_supported(PlanningBorrow<const exchange::ShuffleExchangeLike>) const override;
private:
    struct ShuffleStageInfo { PlanningBorrow<const ShuffleQueryStageExec> stage; std::optional<PartitionSpecs> specs; };
    struct CoalesceGroup { std::vector<ShuffleStageInfo> stages; bool has_exploding_join; };
    static std::optional<ShuffleStageInfo> shuffle_stage_info(const Ptr &);
    static std::vector<ShuffleStageInfo> collect_shuffle_stage_infos(const Ptr &);
    std::vector<CoalesceGroup> collect_coalesce_groups(const Ptr &, bool exploding = false) const;
    static bool children_need_compatible_partitioning(const Ptr &);
    static bool is_exploding_join(const Ptr &);
    int64_t advisory_partition_size(const CoalesceGroup &) const;
    static Ptr update_shuffle_reads(const Ptr &, const std::map<int32_t, PartitionSpecs> &);
    catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>, StoredParallelism> fields_;
};
} // namespace lemo::execution::adaptive
