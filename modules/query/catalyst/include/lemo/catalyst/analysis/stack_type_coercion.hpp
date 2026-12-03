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
#include "lemo/catalyst/analysis/type_coercion_rule.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
namespace lemo::catalyst {
class StackTypeCoercion final : public execution::PlanningHeapObject {
public:
    using Binder = PlanningClosure<PlanningBorrow<const Stack>(const PlanningBorrow<const Stack> &)>;
private:
    struct GCArgs { std::tuple<typename FieldCodec<Binder>::Stored> fields; };
    friend struct NodeFactory<StackTypeCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, Binder binder = {}) { return {{FieldCodec<Binder>::store(access, binder)}}; }
public:
    StackTypeCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    Expression::Ptr apply(const Expression::Ptr &) const;
    // Native row facts substitute for Spark Stack's lazy expression eval.
    PlanningBorrow<const Stack> bind_num_rows(const PlanningBorrow<const Stack> &) const;
private:

private:
    Binder binder_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<Binder>::Stored>::read(access, fields_.get<0>()); }
    PlanningFields<typename FieldCodec<Binder>::Stored> fields_;
};
class StackCoercion final : public TypeCoercionRule {
public:
private:
    struct GCArgs { std::string rule_name; bool testing; std::tuple<cppgc::Member<const StackTypeCoercion>> fields; };
    friend struct NodeFactory<StackCoercion>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const StackTypeCoercion> helper, bool testing_rules = false) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$StackCoercion");
        if (!helper) throw std::invalid_argument("StackCoercion requires native services");
        return {std::move(rule_name), testing_rules, {access.member(helper)}};
    }
public:
    StackCoercion(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TypeCoercionRule(access, std::move(args.rule_name), args.testing), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { TypeCoercionRule::Trace(visitor); fields_.Trace(visitor); }
    Expression::Rule transform() const override;
private:
    PlanningBorrow<const StackTypeCoercion> helper() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const StackTypeCoercion>> fields_;
};
} // namespace lemo::catalyst
