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

// Spark 4.0.1 AQEShuffleReadExec.scala, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/adaptive/query_stage_exec.hpp"
namespace lemo::catalyst {
template<> struct NativeQualification<execution::NativePartitionSpecs> {
    static execution::NativePartitionSpecs prepare(execution::NativePartitionSpecs value) { return value; }
    static void validate(const execution::NativePartitionSpecs &) {}
};
}
namespace lemo::execution::adaptive {
class AQEShuffleReadExec final : public UnaryExecNode {
    using Specs = catalyst::QualifiedNative<NativePartitionSpecs>;
    struct GCArgs { UnaryExecNode::GCBase base; std::tuple<Specs> fields; };
    friend struct catalyst::NodeFactory<AQEShuffleReadExec>;
    static GCArgs prepare(PlanningOwnerAccess &, SparkPlan::Ptr, PartitionSpecs);
public:
    AQEShuffleReadExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    const PartitionSpecs &partition_specs() const { return fields_.get<0>().get().get(); }
    Attributes output() const override { return child()->output(); }
    bool supports_columnar() const override { return child()->supports_columnar(); }
    catalyst::PartitioningPtr output_partitioning() const override;
    bool has_coalesced_partition() const;
    bool has_skewed_partition() const;
    bool is_local_read() const;
    bool is_coalesced_read() const;
    std::optional<std::vector<int64_t>> partition_data_sizes() const;
    metric::SQLMetricMap metrics() const override;
    // Explicit same-Context overloads support native hosts without a JVM ambient Context.
    metric::SQLMetricMap metrics(SparkContext &) const;
    void send_driver_metrics(SparkContext &) const;
    std::string node_name() const override { return "AQEShuffleRead"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override {
        UnaryExecNode::Trace(visitor); fields_.Trace(visitor); visitor->Trace(partitioning_); shuffle_rdd_.Trace(visitor);
    }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AQEShuffleRead has no expression arguments");
        return copy_with_children({child()});
    }
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
    PlanningRDD::Ptr do_execute_columnar() const override { return do_execute(); }
private:
    catalyst::PlanningFields<Specs> fields_;
    mutable cppgc::Member<const catalyst::Partitioning> partitioning_;
    mutable catalyst::PlanningStageState<PlanningRDD> shuffle_rdd_;
    mutable std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>> metrics_;
    mutable bool sizes_ready_ = false;
    mutable std::optional<std::vector<int64_t>> sizes_;
};
} // namespace lemo::execution::adaptive
