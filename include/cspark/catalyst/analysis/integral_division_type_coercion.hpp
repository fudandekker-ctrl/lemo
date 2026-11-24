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
class IntegralDivisionTypeCoercion final : public execution::PlanningHeapObject, public CastSupport {
private:
    struct GCArgs { PreparedCast cast;  };
    friend struct NodeFactory<IntegralDivisionTypeCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, CastFactory factory = {}) { return {prepare_cast(access, factory)}; }
public:
    IntegralDivisionTypeCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), CastSupport(access, std::move(args.cast)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); CastSupport::Trace(visitor); }
    Expression::Ptr apply(const Expression::Ptr &) const;
};
class IntegralDivision final : public TypeCoercionRule {
public:
    private:
    struct GCArgs { std::string rule_name; bool testing; std::tuple<cppgc::Member<const IntegralDivisionTypeCoercion>> fields; };
    friend struct NodeFactory<IntegralDivision>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const IntegralDivisionTypeCoercion> helper, bool testing_rules = false) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$IntegralDivision");
        if (!helper) throw std::invalid_argument("IntegralDivision requires native services");
        return {std::move(rule_name), testing_rules, {access.member(helper)}};
    }
public:
    IntegralDivision(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TypeCoercionRule(access, std::move(args.rule_name), args.testing), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { TypeCoercionRule::Trace(visitor); fields_.Trace(visitor); }
    Expression::Rule transform() const override;
private:
    PlanningBorrow<const IntegralDivisionTypeCoercion> helper() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const IntegralDivisionTypeCoercion>> fields_;
};
} // namespace cspark::catalyst
