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
// Spark 4.0.1 objects.scala AppendColumnsExec, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/any_function1.hpp"
namespace lemo::execution {
class AppendColumnsExec final : public UnaryExecNode {
public:
    using Serializer = std::vector<PlanningBorrow<const catalyst::NamedExpression>>;
private:
    using StoredSerializer = std::vector<cppgc::Member<const catalyst::NamedExpression>>;
    using Fields = catalyst::PlanningFields<cppgc::Member<const AnyFunction1>, cppgc::Member<const catalyst::Expression>, StoredSerializer>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct catalyst::NodeFactory<AppendColumnsExec>;
    static GCArgs prepare(PlanningOwnerAccess &, AnyFunction1::Ptr, catalyst::Expression::Ptr, Serializer, Ptr);
public:
    AppendColumnsExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    AnyFunction1::Ptr func() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    catalyst::Expression::Ptr deserializer() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    Serializer serializer() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredSerializer>::read(access, fields_.get<2>()); }
    Attributes output() const override;
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    std::string node_name() const override { return "AppendColumns"; }
    std::string arg_string(int32_t) const override { return func()->to_string() + ", " + deserializer()->simple_string() + ", serializers=" + std::to_string(serializer().size()); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"func", quote_json(func()->to_string())}, {"deserializer", deserializer()->to_json()}, {"serializerCount", std::to_string(serializer().size())}}; }
    void Trace(cppgc::Visitor *visitor) const override { UnaryExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    Fields fields_;
};
} // namespace lemo::execution
