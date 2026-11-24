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
struct FunctionArgumentTypeCoercionBindings {
    // Immutable owner/value context lets the backend apply the corresponding
    // native operator's type binding, without transferring computation here.
    using FindWiderType = PlanningClosure<std::optional<AnnotatedType>(const Expression &, const Expression::Children &)>;
    FindWiderType wider_common;
    FindWiderType wider_without_string_promotion;
    CastSupport::CastFactory cast;
    PlanningFieldNameEquality names_equal;
};
class FunctionArgumentTypeCoercion final : public execution::PlanningHeapObject, public CastSupport {
private:
    struct GCArgs { PreparedCast cast; std::tuple<typename FieldCodec<FunctionArgumentTypeCoercionBindings::FindWiderType>::Stored, typename FieldCodec<FunctionArgumentTypeCoercionBindings::FindWiderType>::Stored, typename FieldCodec<PlanningFieldNameEquality>::Stored> fields; };
    friend struct NodeFactory<FunctionArgumentTypeCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, FunctionArgumentTypeCoercionBindings bindings = {}) { return {prepare_cast(access, bindings.cast), {FieldCodec<FunctionArgumentTypeCoercionBindings::FindWiderType>::store(access, bindings.wider_common), FieldCodec<FunctionArgumentTypeCoercionBindings::FindWiderType>::store(access, bindings.wider_without_string_promotion), FieldCodec<PlanningFieldNameEquality>::store(access, bindings.names_equal)}}; }
public:
    FunctionArgumentTypeCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), CastSupport(access, std::move(args.cast)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); CastSupport::Trace(visitor); fields_.Trace(visitor); }
    Expression::Ptr apply(const Expression::Ptr &) const;
private:
    bool have_same_type(const Expression::Children &) const;
    Expression::Children convert(const Expression &, const Expression::Children &, const FunctionArgumentTypeCoercionBindings::FindWiderType &) const;

private:
    FunctionArgumentTypeCoercionBindings::FindWiderType wider_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<FunctionArgumentTypeCoercionBindings::FindWiderType>::Stored>::read(access, fields_.get<0>()); }
    FunctionArgumentTypeCoercionBindings::FindWiderType without_string_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<FunctionArgumentTypeCoercionBindings::FindWiderType>::Stored>::read(access, fields_.get<1>()); }
    FieldNameEquality names_equal_value() const {
        auto access = CurrentAccess::get();
        const auto callback = FieldRead<typename FieldCodec<PlanningFieldNameEquality>::Stored>::read(access, fields_.get<2>());
        return callback ? FieldNameEquality([callback](const std::string &a, const std::string &b) { return callback(a, b); }) : FieldNameEquality{};
    }
    PlanningFields<typename FieldCodec<FunctionArgumentTypeCoercionBindings::FindWiderType>::Stored, typename FieldCodec<FunctionArgumentTypeCoercionBindings::FindWiderType>::Stored, typename FieldCodec<PlanningFieldNameEquality>::Stored> fields_;
};
class FunctionArgumentConversion final : public TypeCoercionRule {
public:
private:
    struct GCArgs { std::string rule_name; bool testing; std::tuple<cppgc::Member<const FunctionArgumentTypeCoercion>> fields; };
    friend struct NodeFactory<FunctionArgumentConversion>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const FunctionArgumentTypeCoercion> helper, bool testing_rules = false) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$FunctionArgumentConversion");
        if (!helper) throw std::invalid_argument("FunctionArgumentConversion requires native services");
        return {std::move(rule_name), testing_rules, {access.member(helper)}};
    }
public:
    FunctionArgumentConversion(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TypeCoercionRule(access, std::move(args.rule_name), args.testing), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { TypeCoercionRule::Trace(visitor); fields_.Trace(visitor); }
    Expression::Rule transform() const override;
private:
    PlanningBorrow<const FunctionArgumentTypeCoercion> helper() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const FunctionArgumentTypeCoercion>> fields_;
};
} // namespace cspark::catalyst
