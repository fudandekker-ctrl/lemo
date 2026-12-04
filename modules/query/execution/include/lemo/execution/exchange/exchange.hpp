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
#include "lemo/execution/spark_plan.hpp"
#include "lemo/catalyst/expressions/attribute_map.hpp"

namespace lemo::execution::exchange {
// Exchange.scala. Concrete Shuffle/Broadcast execution and materialization are
// separate source modules; this abstract node introduces no local data boundary.
class Exchange : public UnaryExecNode {
public:
    Attributes output() const override { return child()->output(); }
    std::string arg_string(int32_t max_fields = 25) const override;
protected:
    Exchange(PlanningOwnerAccess &access, GCBase &&base) noexcept : UnaryExecNode(access, std::move(base)) {}
    std::vector<catalyst::TreePattern> node_patterns() const final override {
        return {catalyst::TreePattern::EXCHANGE};
    }
};
class ReusedExchangeExec final : public LeafExecNode {
    using Stored = std::tuple<std::vector<cppgc::Member<const catalyst::Attribute>>, cppgc::Member<const Exchange>,
        std::optional<catalyst::AttributeMapStored<catalyst::AttributePtr>>>;
    struct GCArgs { LeafExecNode::GCBase base; Stored fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<ReusedExchangeExec>;
    static Prepared prepare(PlanningOwnerAccess &, Attributes, PlanningBorrow<const Exchange>);
public:
    ReusedExchangeExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    PlanningBorrow<const Exchange> child() const { return catalyst::CurrentAccess::get().local(std::get<1>(fields_.get<0>())); }
    Attributes output() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<std::vector<cppgc::Member<const catalyst::Attribute>>>::read(access, std::get<0>(fields_.get<0>())); }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
    bool supports_columnar() const override { return child()->supports_columnar(); }
    catalyst::PartitioningPtr output_partitioning() const override;
    catalyst::SortOrder::Ordering output_ordering() const override;
    std::string node_name() const override { return "ReusedExchange"; }
    std::string arg_string(int32_t max_fields = 25) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string verbose_string_with_operator_id(int32_t max_fields = 25) const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    Ptr do_canonicalize() const override { return child()->canonicalized(); }
    PlanningRDD::Ptr do_execute() const override { return child()->execute(); }
    PlanningRDD::Ptr do_execute_columnar() const override { return child()->execute_columnar(); }
    std::any do_execute_broadcast() const override { return child()->execute_broadcast_payload(); }
private:
public:
    // Source updateAttr is also consumed by local AQE shuffle reads.
    catalyst::Expression::Ptr update_attr(const catalyst::Expression::Ptr &) const;
private:
    mutable catalyst::PlanningFields<Stored> fields_;
};
} // namespace lemo::execution::exchange
