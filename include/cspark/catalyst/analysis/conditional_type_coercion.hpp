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
struct ConditionalTypeCoercionBindings {
    using FindWiderTypeForTwo = PlanningClosure<std::optional<AnnotatedType>(const Expression::Ptr &, const Expression::Ptr &)>;
    // Immutable values carry native literal binding context. They are THEN
    // values followed by an existing ELSE. The extra native
    // context preserves DuckDB's ELSE-first binding without adding an LP ELSE.
    using FindWiderCommonType = PlanningClosure<std::optional<AnnotatedType>(const Expression::Children &, bool has_else)>;
    FindWiderTypeForTwo wider_two;
    FindWiderCommonType wider_common;
    CastSupport::CastFactory cast;
    PlanningFieldNameEquality names_equal;
};
class IfTypeCoercion final : public execution::PlanningHeapObject, public CastSupport {
private:
    struct GCArgs { PreparedCast cast; std::tuple<typename FieldCodec<ConditionalTypeCoercionBindings::FindWiderTypeForTwo>::Stored, typename FieldCodec<PlanningFieldNameEquality>::Stored> fields; };
    friend struct NodeFactory<IfTypeCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, ConditionalTypeCoercionBindings bindings = {}) { return {prepare_cast(access, bindings.cast), {FieldCodec<ConditionalTypeCoercionBindings::FindWiderTypeForTwo>::store(access, bindings.wider_two), FieldCodec<PlanningFieldNameEquality>::store(access, bindings.names_equal)}}; }
public:
    IfTypeCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), CastSupport(access, std::move(args.cast)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); CastSupport::Trace(visitor); fields_.Trace(visitor); }
    Expression::Ptr apply(const Expression::Ptr &) const;
private:

private:
    ConditionalTypeCoercionBindings::FindWiderTypeForTwo wider_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<ConditionalTypeCoercionBindings::FindWiderTypeForTwo>::Stored>::read(access, fields_.get<0>()); }
    FieldNameEquality names_equal_value() const {
        auto access = CurrentAccess::get();
        const auto callback = FieldRead<typename FieldCodec<PlanningFieldNameEquality>::Stored>::read(access, fields_.get<1>());
        return callback ? FieldNameEquality([callback](const std::string &a, const std::string &b) { return callback(a, b); }) : FieldNameEquality{};
    }
    PlanningFields<typename FieldCodec<ConditionalTypeCoercionBindings::FindWiderTypeForTwo>::Stored, typename FieldCodec<PlanningFieldNameEquality>::Stored> fields_;
};
class CaseWhenTypeCoercion final : public execution::PlanningHeapObject, public CastSupport {
private:
    struct GCArgs { PreparedCast cast; std::tuple<typename FieldCodec<ConditionalTypeCoercionBindings::FindWiderCommonType>::Stored, typename FieldCodec<PlanningFieldNameEquality>::Stored> fields; };
    friend struct NodeFactory<CaseWhenTypeCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, ConditionalTypeCoercionBindings bindings = {}) { return {prepare_cast(access, bindings.cast), {FieldCodec<ConditionalTypeCoercionBindings::FindWiderCommonType>::store(access, bindings.wider_common), FieldCodec<PlanningFieldNameEquality>::store(access, bindings.names_equal)}}; }
public:
    CaseWhenTypeCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), CastSupport(access, std::move(args.cast)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); CastSupport::Trace(visitor); fields_.Trace(visitor); }
    Expression::Ptr apply(const Expression::Ptr &) const;
private:

private:
    ConditionalTypeCoercionBindings::FindWiderCommonType wider_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<ConditionalTypeCoercionBindings::FindWiderCommonType>::Stored>::read(access, fields_.get<0>()); }
    FieldNameEquality names_equal_value() const {
        auto access = CurrentAccess::get();
        const auto callback = FieldRead<typename FieldCodec<PlanningFieldNameEquality>::Stored>::read(access, fields_.get<1>());
        return callback ? FieldNameEquality([callback](const std::string &a, const std::string &b) { return callback(a, b); }) : FieldNameEquality{};
    }
    PlanningFields<typename FieldCodec<ConditionalTypeCoercionBindings::FindWiderCommonType>::Stored, typename FieldCodec<PlanningFieldNameEquality>::Stored> fields_;
};
class IfCoercion final : public TypeCoercionRule {
public:
private:
    struct GCArgs { std::string rule_name; bool testing; std::tuple<cppgc::Member<const IfTypeCoercion>> fields; };
    friend struct NodeFactory<IfCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const IfTypeCoercion> helper, bool testing_rules = false) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$IfCoercion");
        if (!helper) throw std::invalid_argument("IfCoercion requires native services");
        return {std::move(rule_name), testing_rules, {access.member(helper)}};
    }
public:
    IfCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TypeCoercionRule(access, std::move(args.rule_name), args.testing), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { TypeCoercionRule::Trace(visitor); fields_.Trace(visitor); }
    Expression::Rule transform() const override;
private:
    PlanningBorrow<const IfTypeCoercion> helper() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const IfTypeCoercion>> fields_;
};
class CaseWhenCoercion final : public TypeCoercionRule {
public:
private:
    struct GCArgs { std::string rule_name; bool testing; std::tuple<cppgc::Member<const CaseWhenTypeCoercion>> fields; };
    friend struct NodeFactory<CaseWhenCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const CaseWhenTypeCoercion> helper, bool testing_rules = false) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$CaseWhenCoercion");
        if (!helper) throw std::invalid_argument("CaseWhenCoercion requires native services");
        return {std::move(rule_name), testing_rules, {access.member(helper)}};
    }
public:
    CaseWhenCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TypeCoercionRule(access, std::move(args.rule_name), args.testing), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { TypeCoercionRule::Trace(visitor); fields_.Trace(visitor); }
    Expression::Rule transform() const override;
private:
    PlanningBorrow<const CaseWhenTypeCoercion> helper() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const CaseWhenTypeCoercion>> fields_;
};
} // namespace cspark::catalyst
