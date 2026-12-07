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
#include "lemo/execution/exchange/exchange.hpp"

namespace lemo::execution::exchange {
// Source identities encode optimization permissions. They are plan fields, not
// a runtime heuristic or an instruction to change the number of tasks here.
enum class ShuffleOrigin {
    ENSURE_REQUIREMENTS,
    REPARTITION_BY_COL,
    REPARTITION_BY_NUM,
    REBALANCE_PARTITIONS_BY_NONE,
    REBALANCE_PARTITIONS_BY_COL,
    REQUIRED_BY_STATEFUL_OPERATOR
};
const char *shuffle_origin_name(ShuffleOrigin);

// Planning portion of the original common role. Asynchronous submission,
// map-output statistics, shuffle ID and cancellation remain runtime dependencies;
// this class does not fabricate their interfaces or state machines.
class ShuffleExchangeLike : public Exchange {
public:
    virtual ShuffleOrigin shuffle_origin() const = 0;
    virtual std::optional<int64_t> advisory_partition_size() const = 0;
protected:
    ShuffleExchangeLike(PlanningOwnerAccess &access, GCBase &&base) noexcept : Exchange(access, std::move(base)) {}
};
class ShuffleExchangeExec final : public ShuffleExchangeLike {
    using Stored = std::tuple<cppgc::Member<const catalyst::Partitioning>, ShuffleOrigin, std::optional<int64_t>>;
    struct GCArgs { GCBase base; Stored fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<ShuffleExchangeExec>;
    static Prepared prepare(PlanningOwnerAccess &, catalyst::PartitioningPtr, Ptr,
        ShuffleOrigin = ShuffleOrigin::ENSURE_REQUIREMENTS, std::optional<int64_t> = {});
public:
    ShuffleExchangeExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    catalyst::PartitioningPtr output_partitioning() const override { return catalyst::CurrentAccess::get().local(std::get<0>(fields_.get<0>())); }
    ShuffleOrigin shuffle_origin() const override { return std::get<1>(fields_.get<0>()); }
    std::optional<int64_t> advisory_partition_size() const override { return std::get<2>(fields_.get<0>()); }
    void Trace(cppgc::Visitor *v) const override { ShuffleExchangeLike::Trace(v); fields_.Trace(v); }
    std::string node_name() const override { return "Exchange"; }
    std::string arg_string(int32_t max_fields = 25) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<Stored> fields_;
};
// Eligibility based on the PP alone. Actual parent, storage and Range proofs
// are checked by the native RDD backend.
enum class NativeShuffleLayout { Unsupported, Single, Hash, Range, RoundRobin };
NativeShuffleLayout native_shuffle_layout(const ShuffleExchangeExec &);

} // namespace lemo::execution::exchange
