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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/native_callable.hpp"
namespace cspark::catalyst {
template<class Base> class ObjectProducingNode;
class ObjectProducer {
public:
    virtual ~ObjectProducer() = default;
    virtual AttributePtr output_obj_attr() const = 0;
private:
    ObjectProducer() = default;
    template<class Base> friend class ObjectProducingNode;
};
// Composes the source trait with its real node family, including consumers.
template<class Base> class ObjectProducingNode : public Base, public ObjectProducer {
public:
    using Base::Base;
    LogicalPlan::Attributes output() const override { return {this->output_obj_attr()}; }
    AttributeSet produced_attributes() const override { return AttributeSet(this->output_obj_attr()); }
};
class ObjectConsumer : public ReferenceAllColumns<UnaryNode> {
public:
    AttributePtr input_obj_attr() const { return child()->output().at(0); }
protected:
    explicit ObjectConsumer(Ptr child) : ReferenceAllColumns<UnaryNode>(std::move(child)) {
        if (this->child()->output().size() != 1) throw std::invalid_argument("ObjectConsumer child must output exactly one object field");
    }
};
class DeserializeToObject final : public ObjectProducingNode<UnaryNode> {
public:
    DeserializeToObject(Expression::Ptr deserializer, AttributePtr output_obj_attr, Ptr child);
    const Expression::Ptr &deserializer() const { return deserializer_; }
    AttributePtr output_obj_attr() const override { return output_; }
    std::string node_name() const override { return "DeserializeToObject"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {deserializer_, output_}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::DESERIALIZE_TO_OBJECT}; }
private:
    const Expression::Ptr deserializer_;
    const AttributePtr output_;
};
class SerializeFromObject final : public ObjectConsumer {
public:
    using Serializer = std::vector<Named>;
    SerializeFromObject(Serializer serializer, Ptr child);
    const Serializer &serializer() const { return serializer_; }
    Attributes output() const override;
    std::string node_name() const override { return "SerializeFromObject"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {serializer_.begin(), serializer_.end()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::SERIALIZE_FROM_OBJECT}; }
private:
    const Serializer serializer_;
};
class AppendColumns final : public UnaryNode {
public:
    using Serializer = std::vector<Named>;
    AppendColumns(NativeCallablePtr func, duckdb::LogicalType argument_class, PlanSchema argument_schema,
        Expression::Ptr deserializer, Serializer serializer, Ptr child);
    const NativeCallablePtr &func() const { return func_; }
    const duckdb::LogicalType &argument_class() const { return argument_class_; }
    const PlanSchema &argument_schema() const { return argument_schema_; }
    const Expression::Ptr &deserializer() const { return deserializer_; }
    const Serializer &serializer() const { return serializer_; }
    Attributes new_columns() const;
    Attributes output() const override;
    bool deterministic() const override { return func_->deterministic() && UnaryNode::deterministic(); }
    std::string node_name() const override { return "AppendColumns"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::APPEND_COLUMNS}; }
private:
    const NativeCallablePtr func_;
    const duckdb::LogicalType argument_class_;
    const PlanSchema argument_schema_;
    const Expression::Ptr deserializer_;
    const Serializer serializer_;
};
} // namespace cspark::catalyst
