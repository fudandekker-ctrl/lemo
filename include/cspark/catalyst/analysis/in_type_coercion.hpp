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
namespace cspark::catalyst {
struct InTypeCoercionBindings {
    // Expressions retain the backend's literal-sensitive binding context.
    using FindWiderTypeForTwo = PlanningClosure<std::optional<AnnotatedType>(const Expression::Ptr &, const Expression::Ptr &)>;
    using FindWiderCommonType = PlanningClosure<std::optional<AnnotatedType>(const Expression::Children &)>;
    FindWiderTypeForTwo wider_two;
    FindWiderCommonType wider_common;
    CastSupport::CastFactory cast;
};
class InTypeCoercion final : public execution::PlanningHeapObject, public CastSupport {
private:
    struct GCArgs { PreparedCast cast; std::tuple<typename FieldCodec<InTypeCoercionBindings::FindWiderTypeForTwo>::Stored, typename FieldCodec<InTypeCoercionBindings::FindWiderCommonType>::Stored> fields; };
    friend struct NodeFactory<InTypeCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, InTypeCoercionBindings bindings = {}) { return {prepare_cast(access, bindings.cast), {FieldCodec<InTypeCoercionBindings::FindWiderTypeForTwo>::store(access, bindings.wider_two), FieldCodec<InTypeCoercionBindings::FindWiderCommonType>::store(access, bindings.wider_common)}}; }
public:
    InTypeCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), CastSupport(access, std::move(args.cast)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); CastSupport::Trace(visitor); fields_.Trace(visitor); }
    Expression::Ptr apply(const Expression::Ptr &) const;
private:

private:
    InTypeCoercionBindings::FindWiderTypeForTwo wider_two_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<InTypeCoercionBindings::FindWiderTypeForTwo>::Stored>::read(access, fields_.get<0>()); }
    InTypeCoercionBindings::FindWiderCommonType wider_common_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<InTypeCoercionBindings::FindWiderCommonType>::Stored>::read(access, fields_.get<1>()); }
    PlanningFields<typename FieldCodec<InTypeCoercionBindings::FindWiderTypeForTwo>::Stored, typename FieldCodec<InTypeCoercionBindings::FindWiderCommonType>::Stored> fields_;
};
class InConversion final : public TypeCoercionRule {
public:
private:
    struct GCArgs { std::string rule_name; bool testing; std::tuple<cppgc::Member<const InTypeCoercion>> fields; };
    friend struct NodeFactory<InConversion>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const InTypeCoercion> helper, bool testing_rules = false) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$InConversion");
        if (!helper) throw std::invalid_argument("InConversion requires native services");
        return {std::move(rule_name), testing_rules, {access.member(helper)}};
    }
public:
    InConversion(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TypeCoercionRule(access, std::move(args.rule_name), args.testing), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { TypeCoercionRule::Trace(visitor); fields_.Trace(visitor); }
    Expression::Rule transform() const override;
private:
    PlanningBorrow<const InTypeCoercion> helper() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const InTypeCoercion>> fields_;
};
} // namespace cspark::catalyst
