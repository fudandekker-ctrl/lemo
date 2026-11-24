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
#include "cspark/catalyst/expressions/binary_comparison.hpp"
namespace cspark::catalyst {
struct StringPromotionTypeCoercionBindings {
    using CommonType = PlanningClosure<std::optional<AnnotatedType>(const PlanningBorrow<const BinaryComparison> &)>;
    CommonType comparison_type;
    CastSupport::CastFactory cast;
};
class StringPromotionTypeCoercion final : public execution::PlanningHeapObject, public CastSupport {
private:
    struct GCArgs { PreparedCast cast; std::tuple<typename FieldCodec<StringPromotionTypeCoercionBindings::CommonType>::Stored> fields; };
    friend struct NodeFactory<StringPromotionTypeCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, StringPromotionTypeCoercionBindings bindings = {}) { return {prepare_cast(access, bindings.cast), {FieldCodec<StringPromotionTypeCoercionBindings::CommonType>::store(access, bindings.comparison_type)}}; }
public:
    StringPromotionTypeCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), CastSupport(access, std::move(args.cast)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); CastSupport::Trace(visitor); fields_.Trace(visitor); }
    Expression::Ptr apply(const Expression::Ptr &) const;
private:

private:
    StringPromotionTypeCoercionBindings::CommonType common_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<StringPromotionTypeCoercionBindings::CommonType>::Stored>::read(access, fields_.get<0>()); }
    PlanningFields<typename FieldCodec<StringPromotionTypeCoercionBindings::CommonType>::Stored> fields_;
};
class PromoteStrings final : public TypeCoercionRule {
public:
private:
    struct GCArgs { std::string rule_name; bool testing; std::tuple<cppgc::Member<const StringPromotionTypeCoercion>> fields; };
    friend struct NodeFactory<PromoteStrings>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const StringPromotionTypeCoercion> helper, bool testing_rules = false) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.TypeCoercion$PromoteStrings");
        if (!helper) throw std::invalid_argument("PromoteStrings requires native services");
        return {std::move(rule_name), testing_rules, {access.member(helper)}};
    }
public:
    PromoteStrings(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TypeCoercionRule(access, std::move(args.rule_name), args.testing), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { TypeCoercionRule::Trace(visitor); fields_.Trace(visitor); }
    Expression::Rule transform() const override;
private:
    PlanningBorrow<const StringPromotionTypeCoercion> helper() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const StringPromotionTypeCoercion>> fields_;
};
} // namespace cspark::catalyst
