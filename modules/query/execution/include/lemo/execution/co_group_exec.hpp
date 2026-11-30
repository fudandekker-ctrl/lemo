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
// Spark 4.0.1 objects.scala CoGroupExec, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/object_producer_exec.hpp"
#include "lemo/execution/co_group_function3.hpp"
namespace lemo::execution {
class CoGroupExec final : public ObjectProducingExecNode<BinaryExecNode> {
    using Shape = ObjectProducingExecNode<BinaryExecNode>;
    using StoredAttributes = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using StoredOrdering = std::vector<cppgc::Member<const catalyst::SortOrder>>;
    using Stored = std::tuple<cppgc::Member<const CoGroupFunction3>, cppgc::Member<const catalyst::Expression>,
        cppgc::Member<const catalyst::Expression>, cppgc::Member<const catalyst::Expression>,
        StoredAttributes, StoredAttributes, StoredAttributes, StoredAttributes, StoredOrdering, StoredOrdering,
        cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { GCBase base; Stored fields; };
    friend struct catalyst::NodeFactory<CoGroupExec>;
    static GCArgs prepare(PlanningOwnerAccess &, CoGroupFunction3::Ptr, catalyst::Expression::Ptr, catalyst::Expression::Ptr,
        catalyst::Expression::Ptr, Attributes, Attributes, Attributes, Attributes, catalyst::SortOrder::Ordering,
        catalyst::SortOrder::Ordering, catalyst::AttributePtr, Ptr, Ptr);
public:
    CoGroupExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}
    CoGroupFunction3::Ptr func() const { return catalyst::CurrentAccess::get().local(std::get<0>(fields_.get<0>())); }
    catalyst::Expression::Ptr key_deserializer() const { return catalyst::CurrentAccess::get().local(std::get<1>(fields_.get<0>())); }
    catalyst::Expression::Ptr left_deserializer() const { return catalyst::CurrentAccess::get().local(std::get<2>(fields_.get<0>())); }
    catalyst::Expression::Ptr right_deserializer() const { return catalyst::CurrentAccess::get().local(std::get<3>(fields_.get<0>())); }
    Attributes left_group() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredAttributes>::read(access, std::get<4>(fields_.get<0>())); }
    Attributes right_group() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredAttributes>::read(access, std::get<5>(fields_.get<0>())); }
    Attributes left_attr() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredAttributes>::read(access, std::get<6>(fields_.get<0>())); }
    Attributes right_attr() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredAttributes>::read(access, std::get<7>(fields_.get<0>())); }
    catalyst::SortOrder::Ordering left_order() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredOrdering>::read(access, std::get<8>(fields_.get<0>())); }
    catalyst::SortOrder::Ordering right_order() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredOrdering>::read(access, std::get<9>(fields_.get<0>())); }
    catalyst::AttributePtr output_obj_attr() const override { return catalyst::CurrentAccess::get().local(std::get<10>(fields_.get<0>())); }
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override;
    std::vector<catalyst::SortOrder::Ordering> required_child_ordering() const override;
    std::string node_name() const override { return "CoGroup"; }
    std::string arg_string(int32_t fields) const override { return func()->to_string() + ", " + output_obj_attr()->simple_string(fields); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"func", quote_json(func()->to_string())}, {"outputObjAttr", output_obj_attr()->to_json()}}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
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
} // namespace lemo::execution
