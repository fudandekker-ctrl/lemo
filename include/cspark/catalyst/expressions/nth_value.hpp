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
#include "cspark/catalyst/expressions/window_functions.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
namespace cspark::catalyst {
class NativeNthValueDefinition : public execution::PlanningHeapObject {
protected:
    explicit NativeNthValueDefinition(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~NativeNthValueDefinition() = default;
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
    std::string arg_string(size_t) const override;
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
} // namespace cspark::catalyst
