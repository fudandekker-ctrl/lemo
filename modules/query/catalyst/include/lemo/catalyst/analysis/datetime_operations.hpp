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
#include "lemo/catalyst/analysis/datetime_type_coercion.hpp"
#include "lemo/catalyst/analysis/type_coercion_rule.hpp"
namespace lemo::catalyst {
class DateTimeOperations final : public TypeCoercionRule {
private:
    struct GCArgs { std::string rule_name; bool testing; std::tuple<cppgc::Member<const DateTimeOperationsTypeCoercion>> fields; };
    friend struct NodeFactory<DateTimeOperations>;
    static GCArgs prepare(PlanningOwnerAccess &access, CastSupport::CastFactory factory = {}, bool testing_rules = false) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.TypeCoercion$DateTimeOperations");
        auto helper = NodeFactory<DateTimeOperationsTypeCoercion>::make(access, std::move(factory));
        return {std::move(rule_name), testing_rules, {access.member(helper)}};
    }
public:
    DateTimeOperations(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TypeCoercionRule(access, std::move(args.rule_name), args.testing), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { TypeCoercionRule::Trace(visitor); fields_.Trace(visitor); }
    Expression::Rule transform() const override;
private:
    PlanningBorrow<const DateTimeOperationsTypeCoercion> helper() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const DateTimeOperationsTypeCoercion>> fields_;
};
class AnsiDateTimeOperations final : public TypeCoercionRule {
private:
    struct GCArgs { std::string rule_name; bool testing; std::tuple<cppgc::Member<const AnsiDateTimeOperationsTypeCoercion>> fields; };
    friend struct NodeFactory<AnsiDateTimeOperations>;
    static GCArgs prepare(PlanningOwnerAccess &access, CastSupport::CastFactory factory = {}, bool testing_rules = false) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.AnsiTypeCoercion$DateTimeOperations");
        auto helper = NodeFactory<AnsiDateTimeOperationsTypeCoercion>::make(access, std::move(factory));
        return {std::move(rule_name), testing_rules, {access.member(helper)}};
    }
public:
    AnsiDateTimeOperations(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TypeCoercionRule(access, std::move(args.rule_name), args.testing), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { TypeCoercionRule::Trace(visitor); fields_.Trace(visitor); }
    Expression::Rule transform() const override;
private:
    PlanningBorrow<const AnsiDateTimeOperationsTypeCoercion> helper() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const AnsiDateTimeOperationsTypeCoercion>> fields_;
};
class AnsiGetDateFieldOperations final : public TypeCoercionRule {
private:
    struct GCArgs { std::string rule_name; bool testing; std::tuple<cppgc::Member<const AnsiGetDateFieldOperationsTypeCoercion>> fields; };
    friend struct NodeFactory<AnsiGetDateFieldOperations>;
    static GCArgs prepare(PlanningOwnerAccess &access, CastSupport::CastFactory factory = {}, bool testing_rules = false) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.analysis.AnsiTypeCoercion$GetDateFieldOperations");
        auto helper = NodeFactory<AnsiGetDateFieldOperationsTypeCoercion>::make(access, std::move(factory));
        return {std::move(rule_name), testing_rules, {access.member(helper)}};
    }
public:
    AnsiGetDateFieldOperations(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TypeCoercionRule(access, std::move(args.rule_name), args.testing), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { TypeCoercionRule::Trace(visitor); fields_.Trace(visitor); }
    Expression::Rule transform() const override;
private:
    PlanningBorrow<const AnsiGetDateFieldOperationsTypeCoercion> helper() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const AnsiGetDateFieldOperationsTypeCoercion>> fields_;
};
} // namespace lemo::catalyst
