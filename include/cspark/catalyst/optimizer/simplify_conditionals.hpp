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
#include "cspark/catalyst/expressions/binary_comparison.hpp"

namespace cspark::catalyst {
class SimplifyConditionals final : public Rule<LogicalPlan> {
public:
    // Query-scoped native binding only; all rewrite policy belongs to this rule.
    using EqualityFactory = PlanningClosure<PlanningBorrow<const EqualNullSafe>(
        const Expression::Ptr &, const Expression::Ptr &)>;
private:
    struct GCArgs { std::string rule_name; std::tuple<typename FieldCodec<EqualityFactory>::Stored> fields; };
    friend struct NodeFactory<SimplifyConditionals>;
    static GCArgs prepare(PlanningOwnerAccess &access, EqualityFactory equality = {}) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.SimplifyConditionals");
        return {std::move(rule_name), {FieldCodec<EqualityFactory>::store(access, equality)}};
    }
public:
    SimplifyConditionals(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    Expression::Ptr boolean_result(const Expression::Ptr &, bool negate) const;
    std::optional<Expression::Ptr> simplify(const Expression::Ptr &) const;

private:
    EqualityFactory equality_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<EqualityFactory>::Stored>::read(access, fields_.get<0>()); }
    PlanningFields<typename FieldCodec<EqualityFactory>::Stored> fields_;
};
} // namespace cspark::catalyst
