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

// Spark 4.0.1 SerializeFromObjectExec, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/object_consumer_exec.hpp"
#include "lemo/execution/codegen_support.hpp"
namespace lemo::execution {
class SerializeFromObjectExec final : public CodegenSupportNode<ObjectConsumerExec> {
    using Shape = CodegenSupportNode<ObjectConsumerExec>;
public:
    using Serializer = std::vector<PlanningBorrow<const catalyst::NamedExpression>>;
private:
    using StoredSerializer = std::vector<cppgc::Member<const catalyst::NamedExpression>>;
    using Fields = catalyst::PlanningFields<StoredSerializer>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct catalyst::NodeFactory<SerializeFromObjectExec>;
    static GCArgs prepare(PlanningOwnerAccess &, Serializer, Ptr);
public:
    SerializeFromObjectExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Serializer serializer() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredSerializer>::read(access, fields_.get<0>()); }
    Attributes output() const override;
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    InputRDDs input_rdds() const override;
    std::string do_consume(Context &, const ExprCodes &, ExprCode) const override;
    std::string node_name() const override { return "SerializeFromObject"; }
    std::string arg_string(int32_t) const override { return "serializers=" + std::to_string(serializer().size()); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"serializerCount", std::to_string(serializer().size())}}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
    std::string do_produce(Context &) const override;
private:
    CodegenSupport::Ptr child_codegen() const;
    Fields fields_;
};
} // namespace lemo::execution
