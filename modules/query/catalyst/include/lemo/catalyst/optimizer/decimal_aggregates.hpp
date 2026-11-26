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
#include "lemo/catalyst/expressions/decimal_expressions.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/rules/rule.hpp"
namespace lemo::catalyst {
enum class DecimalAggregateKind { None, Sum, Average };
// The provider proves native aggregate identity and error/overflow equivalence.
// It binds primitives; the relational rewrite stays in DecimalAggregates.
class DecimalAggregateBackend : public execution::PlanningHeapObject {
protected:
    explicit DecimalAggregateBackend(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual DecimalAggregateKind qualify(const AggregateExpression &, bool window) const = 0;
    virtual PlanningBorrow<const UnscaledValue> bind_unscaled(const PlanningBorrow<const UnscaledValue> &) const = 0;
    virtual PlanningBorrow<const AggregateFunction> bind_aggregate(DecimalAggregateKind, Expression::Ptr,
        const AggregateFunction &) const = 0;
    virtual PlanningBorrow<const MakeDecimal> bind_decimal(const PlanningBorrow<const MakeDecimal> &) const = 0;
    virtual PlanningBorrow<const Divide> bind_divide(const PlanningBorrow<const Divide> &) const = 0;
    virtual PlanningBorrow<const Cast> bind_cast(const PlanningBorrow<const Cast> &) const = 0;
};
class DecimalAggregates final : public Rule<LogicalPlan> {
    struct GCArgs { std::string name; std::tuple<cppgc::Member<const DecimalAggregateBackend>> fields; };
    friend struct NodeFactory<DecimalAggregates>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const DecimalAggregateBackend> backend = {}) {
        return {"org.apache.spark.sql.catalyst.optimizer.DecimalAggregates", {access.member(backend)}};
    }
public:
    DecimalAggregates(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *v) const override { Rule<LogicalPlan>::Trace(v); fields_.Trace(v); }
private:
    Expression::Ptr rewrite(const Expression::Ptr &) const;
    PlanningBorrow<const DecimalAggregateBackend> backend() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const DecimalAggregateBackend>> fields_;
};
} // namespace lemo::catalyst
