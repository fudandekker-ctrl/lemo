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
// Fixed Spark 4.0.1 windowExpressions.scala:738–817; state and calculation stay native.
#pragma once
#include "lemo/catalyst/expressions/window_functions.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
namespace lemo::catalyst {
enum class NativeValueWindowKind { NthValue, Lead, Lag, LastValue };
class NativeNthValueDefinition : public execution::PlanningHeapObject {
protected:
    explicit NativeNthValueDefinition(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~NativeNthValueDefinition() = default;
    virtual NativeValueWindowKind value_window_kind() const { return NativeValueWindowKind::NthValue; }
    virtual const duckdb::LogicalType &input_type() const = 0;
    virtual int32_t offset() const = 0;
    virtual bool ignore_nulls() const = 0;
    virtual bool deterministic() const = 0;
    virtual bool equals(const NativeNthValueDefinition &) const = 0;
    virtual size_t hash_code() const = 0;
};
class NthValue final : public BinaryLike<AggregateFunction>, public AggregateWindowFunction,
    public OffsetWindowFunction, public ImplicitCastInputTypes {
public:
    using Definition = PlanningBorrow<const NativeNthValueDefinition>;
private:
    using Fields = PlanningFields<bool, cppgc::Member<const NativeNthValueDefinition>, cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<AggregateFunction>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<NthValue>;
    static Prepared prepare(PlanningOwnerAccess &, Ptr, Ptr, bool = false, Definition = {});
public:
    NthValue(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryLike(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {
        BinaryLike<AggregateFunction>::Trace(v);
        AggregateWindowFunction::Trace(v);
        OffsetWindowFunction::Trace(v);
        fields_.Trace(v);
    }
    Ptr input() const override { return left(); }
    Ptr offset() const override { return right(); }
    Ptr default_value() const override;
    bool ignore_nulls() const override { return fields_.get<0>(); }
    Definition definition() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<1>()); }
    bool binding_matches_input() const;
    bool resolved() const override { return children_resolved() && check_input_data_types().is_success() && binding_matches_input(); }
    duckdb::LogicalType data_type() const override { return input()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return input()->type_annotations(); }
    bool nullable() const override { return true; }
    bool deterministic() const override { return binding_matches_input() && definition()->deterministic() && Expression::deterministic(); }
    bool throwable() const override { return true; }
    InputTypes input_types() const override { return {NativeInputType::any(),NativeInputType::exact(duckdb::LogicalType::INTEGER)}; }
    TypeCheckResult check_input_data_types() const override;
    PlanningBorrow<const WindowFrame> frame() const override { auto access = execution::CurrentAccess::get(); return NodeFactory<UnspecifiedFrame>::make(access); }
    duckdb::LogicalType agg_buffer_schema() const override;
    BufferAttributes agg_buffer_attributes() const override;
    BufferAttributes input_agg_buffer_attributes() const override;
    std::string node_name() const override { return "NthValue"; }
    std::string pretty_name() const override { return "nth_value"; }
    using AggregateFunction::sql;
    std::string sql() const override;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    mutable Fields fields_;
    mutable std::once_flag default_once_;
};
// Shared frameless offset descriptor. Native compilation supplies the lazy
// default projection; this node owns no row buffer or update/merge state.
class LeadLag : public TernaryLike<AggregateFunction>, public FrameLessOffsetWindowFunction, public ImplicitCastInputTypes {
public:
    using Definition = PlanningBorrow<const NativeNthValueDefinition>;
    virtual bool is_lead() const = 0;
    bool accepts_frame(const SpecifiedWindowFrame &) const;
    Ptr input() const override { return first(); }
    Ptr input_offset() const { return second(); }
    Ptr default_value() const override { return third(); }
    Ptr offset() const override;
    bool ignore_nulls() const override { return fields_.get<0>(); }
    Definition definition() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<1>()); }
    bool binding_matches_input() const;
    bool resolved() const override { return children_resolved() && check_input_data_types().is_success() && binding_matches_input(); }
    duckdb::LogicalType data_type() const override { return input()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return input()->type_annotations(); }
    bool nullable() const override { return input()->nullable() || default_value()->nullable(); }
    bool deterministic() const override { return binding_matches_input() && definition()->deterministic() && Expression::deterministic(); }
    bool throwable() const override { return true; }
    InputTypes input_types() const override { return {NativeInputType::any(),NativeInputType::exact(duckdb::LogicalType::INTEGER),NativeInputType::exact(input()->data_type())}; }
    TypeCheckResult check_input_data_types() const override;
    PlanningBorrow<const WindowFrame> frame() const override;
    duckdb::LogicalType agg_buffer_schema() const override;
    BufferAttributes agg_buffer_attributes() const override;
    BufferAttributes input_agg_buffer_attributes() const override;
    std::string pretty_name() const override { return is_lead()?"lead":"lag"; }
    using AggregateFunction::sql;
    std::string sql() const override;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *v) const override {
        TernaryLike<AggregateFunction>::Trace(v);FrameLessOffsetWindowFunction::Trace(v);fields_.Trace(v);
    }
protected:
    using Fields = PlanningFields<bool,cppgc::Member<const NativeNthValueDefinition>,cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; TernaryLike<AggregateFunction>::PreparedChildren children; Fields fields; };
    static GCArgs prepare_lead_lag(PlanningOwnerAccess &, bool, Ptr, Ptr, Ptr, bool, Definition);
    LeadLag(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TernaryLike(access,std::move(args.origin),std::move(args.children)), fields_(std::move(args.fields)) {}
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
};
class Lead final : public LeadLag {
    friend struct NodeFactory<Lead>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr input,Ptr offset={},Ptr value={},bool ignore=false,Definition definition={}) {
        return prepare_lead_lag(access,true,input,offset,value,ignore,definition);
    }
public:
    Lead(PlanningOwnerAccess &access,GCArgs &&args) noexcept : LeadLag(access,std::move(args)) {}
    bool is_lead() const override { return true; }
    std::string node_name() const override { return "Lead"; }
protected:
    Ptr copy_with_children(Children values) const override {
        if(values.size()!=3)throw std::invalid_argument("Lead requires three operands");
        auto access=execution::CurrentAccess::get();return NodeFactory<Lead>::make(access,values[0],values[1],values[2],ignore_nulls(),definition());
    }
};
class Lag final : public LeadLag {
    friend struct NodeFactory<Lag>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr input,Ptr offset={},Ptr value={},bool ignore=false,Definition definition={}) {
        return prepare_lead_lag(access,false,input,offset,value,ignore,definition);
    }
public:
    Lag(PlanningOwnerAccess &access,GCArgs &&args) noexcept : LeadLag(access,std::move(args)) {}
    bool is_lead() const override { return false; }
    std::string node_name() const override { return "Lag"; }
protected:
    Ptr copy_with_children(Children values) const override {
        if(values.size()!=3)throw std::invalid_argument("Lag requires three operands");
        auto access=execution::CurrentAccess::get();return NodeFactory<Lag>::make(access,values[0],values[1],values[2],ignore_nulls(),definition());
    }
};
} // namespace lemo::catalyst
