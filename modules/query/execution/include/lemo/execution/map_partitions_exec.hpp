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
// Spark 4.0.1 objects.scala MapPartitionsExec, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/object_consumer_exec.hpp"
#include "lemo/execution/object_producer_exec.hpp"
#include "lemo/execution/object_iterator_function1.hpp"
namespace lemo::execution {
class MapPartitionsExec final : public ObjectProducingExecNode<ObjectConsumerExec> {
    using Shape = ObjectProducingExecNode<ObjectConsumerExec>;
    using Fields = catalyst::PlanningFields<cppgc::Member<const ObjectIteratorFunction1>, cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct catalyst::NodeFactory<MapPartitionsExec>;
    static GCArgs prepare(PlanningOwnerAccess &, ObjectIteratorFunction1::Ptr, catalyst::AttributePtr, Ptr);
public:
    MapPartitionsExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    ObjectIteratorFunction1::Ptr func() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    catalyst::AttributePtr output_obj_attr() const override { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    std::string node_name() const override { return "MapPartitions"; }
    std::string arg_string(int32_t fields) const override { return func()->to_string() + ", " + output_obj_attr()->simple_string(fields); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"func", quote_json(func()->to_string())}, {"outputObjAttr", output_obj_attr()->to_json()}}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {output_obj_attr()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    Fields fields_;
};
} // namespace lemo::execution
