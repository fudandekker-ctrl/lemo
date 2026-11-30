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
// C++ adaptation of Spark 4.0.1 objects.scala:49-101,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/object_producer_exec.hpp"
#include "lemo/execution/codegen_support.hpp"
namespace lemo::execution {
// The source single-object output uses native types/expressions here. JVM safe
// row generation and object codecs are not introduced into the Task pipeline.
class DeserializeToObjectExec final : public CodegenSupportNode<ObjectProducingExecNode<UnaryExecNode>> {
    using Shape = CodegenSupportNode<ObjectProducingExecNode<UnaryExecNode>>;
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const catalyst::Expression>, cppgc::Member<const catalyst::Attribute>> fields; };
    friend struct catalyst::NodeFactory<DeserializeToObjectExec>;
    static GCArgs prepare(PlanningOwnerAccess &, catalyst::Expression::Ptr, catalyst::AttributePtr, Ptr);
public:
    DeserializeToObjectExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    catalyst::Expression::Ptr deserializer() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    catalyst::AttributePtr output_obj_attr() const override { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    InputRDDs input_rdds() const override;
    std::string do_consume(Context &, const ExprCodes &, ExprCode) const override;
    std::string node_name() const override { return "DeserializeToObject"; }
    std::string arg_string(int32_t n) const override { return deserializer()->simple_string(n); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { Shape::Trace(v); fields_.Trace(v); }
protected:
    Expressions expression_arguments() const override { return {deserializer(), output_obj_attr()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override { return deserializer()->hash_code() * 31U + output_obj_attr()->hash_code(); }
    PlanningRDD::Ptr do_execute() const override;
    std::string do_produce(Context &) const override;
private:
    CodegenSupport::Ptr child_codegen() const;
    catalyst::PlanningFields<cppgc::Member<const catalyst::Expression>, cppgc::Member<const catalyst::Attribute>> fields_;
};
} // namespace lemo::execution
