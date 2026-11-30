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
// Apache Spark 4.0.1 UpdatingSessionsExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"

namespace lemo::execution::aggregate {
class UpdatingSessionsExec final : public UnaryExecNode {
    using StoredAttributes = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using Stored = std::tuple<bool, std::optional<int32_t>, StoredAttributes, cppgc::Member<const catalyst::Attribute>, bool>;
    struct GCArgs {
        GCBase base;
        Stored fields;
        std::tuple<StoredAttributes, StoredAttributes> keys;
    };
    friend struct catalyst::NodeFactory<UpdatingSessionsExec>;
    static GCArgs prepare(PlanningOwnerAccess &, bool, std::optional<int32_t>, Attributes,
        catalyst::AttributePtr, Ptr, bool require_all_cluster_keys = false);
public:
    UpdatingSessionsExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryExecNode(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))), keys_(std::move(args.keys)) {}
    bool is_streaming() const { return std::get<0>(fields_.get<0>()); }
    std::optional<int32_t> num_shuffle_partitions() const { return std::get<1>(fields_.get<0>()); }
    Attributes grouping_expression() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredAttributes>::read(access, std::get<2>(fields_.get<0>()));
    }
    catalyst::AttributePtr session_expression() const { return catalyst::CurrentAccess::get().local(std::get<3>(fields_.get<0>())); }
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override;
    std::vector<catalyst::SortOrder::Ordering> required_child_ordering() const override;
    std::string node_name() const override { return "UpdatingSessions"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { UnaryExecNode::Trace(visitor); fields_.Trace(visitor); keys_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    bool require_all_cluster_keys() const { return std::get<4>(fields_.get<0>()); }
    catalyst::PlanningFields<Stored> fields_;
    // The two source eager vals are descriptors, not a row/session buffer.
    catalyst::PlanningFields<StoredAttributes, StoredAttributes> keys_;
};
} // namespace lemo::execution::aggregate
