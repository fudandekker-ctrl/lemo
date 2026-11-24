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
#include "cspark/catalyst/analysis/cast_support.hpp"
#include "cspark/catalyst/analysis/type_coercion_rule.hpp"
#include "cspark/catalyst/expressions/expects_input_types.hpp"
#include "cspark/catalyst/expressions/struct_field.hpp"
namespace cspark::catalyst {
// Source ImplicitTypeCoercion control flow; native services own target choice,
// cast legality and default concrete types. Missing capability is not None.
class ImplicitTypeCoercion final : public execution::PlanningHeapObject, public CastSupport {
public:
    using FindTightestCommonType = PlanningClosure<std::optional<AnnotatedType>(const AnnotatedType &, const AnnotatedType &)>;
    using ImplicitCast = PlanningClosure<std::optional<Expression::Ptr>(const Expression::Ptr &, const NativeInputType &)>;
    using DefaultConcreteType = PlanningClosure<AnnotatedType(const NativeInputType &)>;
    struct NativeBindings {
        FindTightestCommonType common;
        ImplicitCast implicit;
        DefaultConcreteType concrete;
        CastFactory cast;
    };
private:
    struct GCArgs { PreparedCast cast; std::tuple<typename FieldCodec<FindTightestCommonType>::Stored, typename FieldCodec<ImplicitCast>::Stored, typename FieldCodec<DefaultConcreteType>::Stored> fields; };
    friend struct NodeFactory<ImplicitTypeCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, FindTightestCommonType common = {}, ImplicitCast implicit = {}, DefaultConcreteType concrete = {}, CastFactory factory = {}) { return {prepare_cast(access, factory), {FieldCodec<FindTightestCommonType>::store(access, common), FieldCodec<ImplicitCast>::store(access, implicit), FieldCodec<DefaultConcreteType>::store(access, concrete)}}; }
    static GCArgs prepare(PlanningOwnerAccess &access, NativeBindings bindings) {
        return prepare(access, std::move(bindings.common), std::move(bindings.implicit), std::move(bindings.concrete), std::move(bindings.cast));
    }
public:
    ImplicitTypeCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), CastSupport(access, std::move(args.cast)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); CastSupport::Trace(visitor); fields_.Trace(visitor); }
    Expression::Ptr apply(const Expression::Ptr &) const;
private:

private:
    FindTightestCommonType common_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<FindTightestCommonType>::Stored>::read(access, fields_.get<0>()); }
    ImplicitCast implicit_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<ImplicitCast>::Stored>::read(access, fields_.get<1>()); }
    DefaultConcreteType concrete_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<DefaultConcreteType>::Stored>::read(access, fields_.get<2>()); }
    PlanningFields<typename FieldCodec<FindTightestCommonType>::Stored, typename FieldCodec<ImplicitCast>::Stored, typename FieldCodec<DefaultConcreteType>::Stored> fields_;
};
class ImplicitTypeCasts final : public TypeCoercionRule {
public:
private:
    struct GCArgs { std::string rule_name; bool testing; std::tuple<cppgc::Member<const ImplicitTypeCoercion>> fields; };
    friend struct NodeFactory<ImplicitTypeCasts>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const ImplicitTypeCoercion> helper, bool testing_rules = false) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$ImplicitTypeCasts");
        if (!helper) throw std::invalid_argument("ImplicitTypeCasts requires native coercion services");
        return {std::move(rule_name), testing_rules, {access.member(helper)}};
    }
public:
    ImplicitTypeCasts(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TypeCoercionRule(access, std::move(args.rule_name), args.testing), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { TypeCoercionRule::Trace(visitor); fields_.Trace(visitor); }
    Expression::Rule transform() const override;
private:
    PlanningBorrow<const ImplicitTypeCoercion> helper() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const ImplicitTypeCoercion>> fields_;
};
} // namespace cspark::catalyst
