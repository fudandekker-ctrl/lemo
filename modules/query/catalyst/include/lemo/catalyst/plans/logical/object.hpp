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
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/expressions/native_callable.hpp"
#include "lemo/catalyst/plans/logical/object_description_roles.hpp"
namespace lemo::catalyst {
using ObjectFunctionPtr = PlanningBorrow<const NativeFunctionDefinition>;
using ObjectArgumentClassPtr = PlanningBorrow<const ObjectClassDescription>;
class ObjectEncoderPlan;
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
    class PreparedChildren final {
    public:
        PreparedChildren(PreparedChildren &&) noexcept = default;
    private:
        friend class ObjectConsumer;
        explicit PreparedChildren(UnaryLike<LogicalPlan>::PreparedChildren &&children) noexcept : children_(std::move(children)) {}
        UnaryLike<LogicalPlan>::PreparedChildren children_;
    };
    static PreparedChildren prepare_children(PlanningOwnerAccess &access, Children children) {
        auto child = children.empty() ? Ptr{} : children[0];
        auto prepared = UnaryLike<LogicalPlan>::prepare_children(access, std::move(children));
        if (child->output().size()!=1) throw std::invalid_argument("ObjectConsumer child must output exactly one object field");
        return PreparedChildren(std::move(prepared));
    }
    ObjectConsumer(PlanningOwnerAccess &access, PreparedOrigin &&origin, PreparedChildren &&children) noexcept
        : ReferenceAllColumns<UnaryNode>(access, std::move(origin), std::move(children.children_)) {}
};
class DeserializeToObject final : public ObjectProducingNode<UnaryNode> {
private:
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const Expression>, cppgc::Member<const Attribute>> fields;
    };
    friend struct NodeFactory<DeserializeToObject>;
    static GCArgs prepare(PlanningOwnerAccess &, Expression::Ptr, AttributePtr, Ptr);
public:
    DeserializeToObject(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Expression::Ptr deserializer() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    AttributePtr output_obj_attr() const override { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
    void Trace(cppgc::Visitor *visitor) const override { ObjectProducingNode<UnaryNode>::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DeserializeToObject"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {deserializer(), output_obj_attr()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::DESERIALIZE_TO_OBJECT}; }
private:
    PlanningFields<cppgc::Member<const Expression>, cppgc::Member<const Attribute>> fields_;
};
class SerializeFromObject final : public ObjectConsumer {
public:
    using Serializer = std::vector<Named>;
private:
    using StoredSerializer = std::vector<cppgc::Member<const NamedExpression>>;
    struct GCArgs { PreparedOrigin origin; ObjectConsumer::PreparedChildren children; std::tuple<StoredSerializer> fields; };
    friend struct NodeFactory<SerializeFromObject>;
    static GCArgs prepare(PlanningOwnerAccess &, Serializer, Ptr);
public:
    SerializeFromObject(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Serializer serializer() const { auto access = CurrentAccess::get(); return FieldRead<StoredSerializer>::read(access, fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { ObjectConsumer::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override;
    std::string node_name() const override { return "SerializeFromObject"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { const auto values = serializer(); return {values.begin(), values.end()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::SERIALIZE_FROM_OBJECT}; }
private:
    PlanningFields<StoredSerializer> fields_;
};
class AppendColumns final : public UnaryNode {
public:
    using Serializer = std::vector<Named>;
private:
    using StoredSerializer = std::vector<cppgc::Member<const NamedExpression>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const NativeFunctionDefinition>, cppgc::Member<const ObjectClassDescription>, QualifiedNative<PlanSchema>,
            cppgc::Member<const Expression>, StoredSerializer> fields;
    };
    friend struct NodeFactory<AppendColumns>;
    static GCArgs prepare(PlanningOwnerAccess &, ObjectFunctionPtr, ObjectArgumentClassPtr, PlanSchema, Expression::Ptr, Serializer, Ptr);
    static GCArgs prepare(PlanningOwnerAccess &, NativeCallablePtr, duckdb::LogicalType, PlanSchema, Expression::Ptr, Serializer, Ptr);
public:
    AppendColumns(PlanningOwnerAccess &, GCArgs &&) noexcept;
    static PlanningBorrow<const AppendColumns> from_encoders(PlanningOwnerAccess &, ObjectFunctionPtr, PlanningBorrow<const ObjectEncoderPlan> input_encoder,
        PlanningBorrow<const ObjectEncoderPlan> output_encoder, Ptr, Attributes input_attributes = {});
    ObjectFunctionPtr func() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    ObjectArgumentClassPtr argument_class() const { return CurrentAccess::get().local(fields_.get<1>()); }
    const PlanSchema &argument_schema() const { return fields_.get<2>().get(); }
    Expression::Ptr deserializer() const { auto access = CurrentAccess::get(); return access.local(fields_.get<3>()); }
    Serializer serializer() const { auto access = CurrentAccess::get(); return FieldRead<StoredSerializer>::read(access, fields_.get<4>()); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes new_columns() const;
    Attributes output() const override;
    bool deterministic() const override;
    std::string node_name() const override { return "AppendColumns"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::APPEND_COLUMNS}; }
private:
    PlanningFields<cppgc::Member<const NativeFunctionDefinition>, cppgc::Member<const ObjectClassDescription>, QualifiedNative<PlanSchema>,
        cppgc::Member<const Expression>, StoredSerializer> fields_;
};
class TypedFilter final : public UnaryNode {
    using Fields = PlanningFields<cppgc::Member<const NativeFunctionDefinition>, cppgc::Member<const ObjectClassDescription>,
        QualifiedNative<PlanSchema>, cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<TypedFilter>;
    static GCArgs prepare(PlanningOwnerAccess &, ObjectFunctionPtr, ObjectArgumentClassPtr, PlanSchema, Expression::Ptr, Ptr);
    static GCArgs prepare(PlanningOwnerAccess &, NativeCallablePtr, duckdb::LogicalType, PlanSchema, Expression::Ptr, Ptr);
public:
    TypedFilter(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    ObjectFunctionPtr func() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    ObjectArgumentClassPtr argument_class() const { return CurrentAccess::get().local(fields_.get<1>()); }
    const PlanSchema &argument_schema() const { return fields_.get<2>().get(); }
    Expression::Ptr deserializer() const { auto access = CurrentAccess::get(); return access.local(fields_.get<3>()); }
    Attributes output() const override { return child()->output(); }
    static PlanningBorrow<const TypedFilter> from_encoder(PlanningOwnerAccess &, ObjectFunctionPtr, PlanningBorrow<const ObjectEncoderPlan>, Ptr);
    Ptr with_object_producer_child(Ptr) const;
    Expression::Ptr typed_condition(Expression::Ptr) const;
    bool deterministic() const override;
    std::string node_name() const override { return "TypedFilter"; }
    std::string arg_string(int32_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *v) const override { UnaryNode::Trace(v); fields_.Trace(v); }
protected:
    Expressions expression_arguments() const override { return {deserializer()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::TYPED_FILTER}; }
private:
    const Fields fields_;
};

class AppendColumnsWithObject final : public ObjectConsumer {
public:
    using Serializer = SerializeFromObject::Serializer;
private:
    using StoredSerializer = std::vector<cppgc::Member<const NamedExpression>>;
    using Fields = PlanningFields<cppgc::Member<const NativeFunctionDefinition>, StoredSerializer, StoredSerializer>;
    struct GCArgs { PreparedOrigin origin; ObjectConsumer::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<AppendColumnsWithObject>;
    static GCArgs prepare(PlanningOwnerAccess &, ObjectFunctionPtr, Serializer, Serializer, Ptr);
public:
    AppendColumnsWithObject(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ObjectConsumer(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    ObjectFunctionPtr func() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    Serializer child_serializer() const { auto access = CurrentAccess::get(); return FieldRead<StoredSerializer>::read(access, fields_.get<1>()); }
    Serializer new_columns_serializer() const { auto access = CurrentAccess::get(); return FieldRead<StoredSerializer>::read(access, fields_.get<2>()); }
    Attributes output() const override;
    bool deterministic() const override;
    std::string node_name() const override { return "AppendColumnsWithObject"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *v) const override { ObjectConsumer::Trace(v); fields_.Trace(v); }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
