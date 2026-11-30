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
// Apache Spark 4.0.1 AttachDistributedSequenceExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"

namespace lemo::execution::python {
class AttachDistributedSequenceExec final : public UnaryExecNode {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs {
        GCBase base;
        std::tuple<cppgc::Member<const catalyst::Attribute>, StoredOutput> fields;
    };
    friend struct catalyst::NodeFactory<AttachDistributedSequenceExec>;
    static GCArgs prepare(PlanningOwnerAccess &, catalyst::AttributePtr, Ptr);
public:
    AttachDistributedSequenceExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    catalyst::AttributePtr sequence_attr() const {
        return catalyst::CurrentAccess::get().local(fields_.get<0>());
    }
    Attributes output() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<1>());
    }
    catalyst::AttributeSet produced_attributes() const override { return catalyst::AttributeSet(sequence_attr()); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    std::string node_name() const override { return "AttachDistributedSequence"; }
    std::string arg_string(int32_t) const override;
    std::string simple_string(int32_t max_fields = 25) const override { return node_name() + arg_string(max_fields); }
    std::string code_arguments() const override { return sequence_attr()->as_code() + ',' + child()->as_code(); }
    JsonFields json_fields() const override { return {{"sequenceAttr", sequence_attr()->to_json()}}; }
    void cleanup_resources() const override;
    void Trace(cppgc::Visitor *visitor) const override {
        UnaryExecNode::Trace(visitor);
        fields_.Trace(visitor);
        visitor->Trace(cached_);
    }
protected:
    Expressions expression_arguments() const override { return {sequence_attr()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override { return sequence_attr()->hash_code(); }
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<cppgc::Member<const catalyst::Attribute>, StoredOutput> fields_;
    // Source transient cached RDD. Mock execution never acquires a cache;
    // persistence/checkpoint/unpersist behavior remains unimplemented.
    mutable cppgc::Member<const PlanningRDD> cached_;
};
} // namespace lemo::execution::python
