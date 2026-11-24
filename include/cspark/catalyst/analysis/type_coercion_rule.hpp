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
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"

namespace cspark::catalyst {
using PlanningFieldNameEquality = PlanningClosure<bool(const std::string &, const std::string &)>;
class TypeCoercionRule : public Rule<LogicalPlan> {
public:
    using Rule<LogicalPlan>::Rule;
    virtual Expression::Rule transform() const = 0;
    Ptr apply(const Ptr &) const override;
private:
    static Ptr propagate_types(const Ptr &);
};
class CombinedTypeCoercionRule : public TypeCoercionRule {
public:
    using Rules = std::vector<PlanningBorrow<const TypeCoercionRule>>;
private:
    struct GCArgs;
    friend struct NodeFactory<CombinedTypeCoercionRule>;
    static GCArgs prepare(PlanningOwnerAccess &, Rules,
        std::string canonical_name = "org.apache.spark.sql.catalyst.analysis.TypeCoercionBase$CombinedTypeCoercionRule", bool testing_rules = false);
public:
    CombinedTypeCoercionRule(PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *visitor) const override { TypeCoercionRule::Trace(visitor); fields_.Trace(visitor); }
    Expression::Rule transform() const override;
private:
protected:
    struct BaseGCArgs { std::string rule_name; bool testing; std::tuple<std::vector<cppgc::Member<const TypeCoercionRule>>> fields; };
    static BaseGCArgs prepare_base(PlanningOwnerAccess &, Rules, std::string, bool);
    CombinedTypeCoercionRule(PlanningOwnerAccess &, BaseGCArgs &&) noexcept;
private:
    struct GCArgs { BaseGCArgs base; };
    auto rules() const { return member_view(fields_.get<0>()); }
    PlanningFields<std::vector<cppgc::Member<const TypeCoercionRule>>> fields_;
};
// AnsiTypeCoercion.scala:249. Separate source identity keeps ANSI/default
// traversal-pruning facts independent on the same immutable logical plan.
class AnsiCombinedTypeCoercionRule final : public CombinedTypeCoercionRule {
public:
private:
    struct GCArgs { BaseGCArgs base; };
    friend struct NodeFactory<AnsiCombinedTypeCoercionRule>;
    static GCArgs prepare(PlanningOwnerAccess &access, Rules rules, bool testing_rules = false) {
        return {prepare_base(access, std::move(rules), "org.apache.spark.sql.catalyst.analysis.AnsiTypeCoercion$AnsiCombinedTypeCoercionRule", testing_rules)};
    }
public:
    AnsiCombinedTypeCoercionRule(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : CombinedTypeCoercionRule(access, std::move(args.base)) {}
};
} // namespace cspark::catalyst
