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
#include "cspark/catalyst/expressions/binary_operator.hpp"
namespace cspark::catalyst {
struct AnsiStringPromotionTypeCoercionBindings {
    using WiderType = PlanningClosure<std::optional<AnnotatedType>(const AnnotatedType &, const AnnotatedType &)>;
    using BinaryType = PlanningClosure<std::optional<AnnotatedType>(const PlanningBorrow<const BinaryOperator> &)>;
    WiderType wider_type;
    BinaryType binary_type;
    CastSupport::CastFactory cast;
};
class AnsiStringPromotionTypeCoercion final : public execution::PlanningHeapObject, public CastSupport {
private:
    struct GCArgs { PreparedCast cast; std::tuple<typename FieldCodec<AnsiStringPromotionTypeCoercionBindings::WiderType>::Stored, typename FieldCodec<AnsiStringPromotionTypeCoercionBindings::BinaryType>::Stored> fields; };
    friend struct NodeFactory<AnsiStringPromotionTypeCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, AnsiStringPromotionTypeCoercionBindings bindings = {}) { return {prepare_cast(access, bindings.cast), {FieldCodec<AnsiStringPromotionTypeCoercionBindings::WiderType>::store(access, bindings.wider_type), FieldCodec<AnsiStringPromotionTypeCoercionBindings::BinaryType>::store(access, bindings.binary_type)}}; }
public:
    AnsiStringPromotionTypeCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), CastSupport(access, std::move(args.cast)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); CastSupport::Trace(visitor); fields_.Trace(visitor); }
    std::optional<AnnotatedType> find_wider_type_for_string(const AnnotatedType &, const AnnotatedType &) const;
    std::optional<AnnotatedType> find_wider_type_for_string(const PlanningBorrow<const BinaryOperator> &) const;
    Expression::Ptr apply(const Expression::Ptr &) const;
private:

private:
    AnsiStringPromotionTypeCoercionBindings::WiderType wider_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<AnsiStringPromotionTypeCoercionBindings::WiderType>::Stored>::read(access, fields_.get<0>()); }
    AnsiStringPromotionTypeCoercionBindings::BinaryType binary_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<AnsiStringPromotionTypeCoercionBindings::BinaryType>::Stored>::read(access, fields_.get<1>()); }
    PlanningFields<typename FieldCodec<AnsiStringPromotionTypeCoercionBindings::WiderType>::Stored, typename FieldCodec<AnsiStringPromotionTypeCoercionBindings::BinaryType>::Stored> fields_;
};
class AnsiPromoteStrings final : public TypeCoercionRule {
public:
private:
    struct GCArgs { std::string rule_name; bool testing; std::tuple<cppgc::Member<const AnsiStringPromotionTypeCoercion>> fields; };
    friend struct NodeFactory<AnsiPromoteStrings>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const AnsiStringPromotionTypeCoercion> helper, bool testing_rules = false) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.AnsiTypeCoercion$PromoteStrings");
        if (!helper) throw std::invalid_argument("AnsiPromoteStrings requires native services");
        return {std::move(rule_name), testing_rules, {access.member(helper)}};
    }
public:
    AnsiPromoteStrings(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TypeCoercionRule(access, std::move(args.rule_name), args.testing), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { TypeCoercionRule::Trace(visitor); fields_.Trace(visitor); }
    Expression::Rule transform() const override;
private:
    PlanningBorrow<const AnsiStringPromotionTypeCoercion> helper() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const AnsiStringPromotionTypeCoercion>> fields_;
};
} // namespace cspark::catalyst
