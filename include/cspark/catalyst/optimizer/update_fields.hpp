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
#include "cspark/catalyst/expressions/update_fields.hpp"
namespace cspark::catalyst {
class OptimizeUpdateFields final : public Rule<LogicalPlan> {
public:
    using Binder = PlanningClosure<PlanningBorrow<const UpdateFields>(const PlanningBorrow<const UpdateFields> &)>;
private:
    struct GCArgs { std::string rule_name; std::tuple<typename FieldCodec<Binder>::Stored> fields; };
    friend struct NodeFactory<OptimizeUpdateFields>;
    static GCArgs prepare(PlanningOwnerAccess &access, Binder binder = {}) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.OptimizeUpdateFields");
        return {std::move(rule_name), {FieldCodec<Binder>::store(access, binder)}};
    }
public:
    OptimizeUpdateFields(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    std::optional<Expression::Ptr> optimize_update_fields(const Expression::Ptr &) const;
    Ptr apply(const Ptr &) const override;
private:
    PlanningBorrow<const UpdateFields> prepare(const UpdateFields &, Expression::Ptr, UpdateFields::Operations) const;

private:
    Binder binder_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<Binder>::Stored>::read(access, fields_.get<0>()); }
    PlanningFields<typename FieldCodec<Binder>::Stored> fields_;
};
class ReplaceUpdateFieldsExpression final : public Rule<LogicalPlan> {
private:
    struct GCArgs { std::string rule_name; };
    friend struct NodeFactory<ReplaceUpdateFieldsExpression>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {"org.apache.spark.sql.catalyst.optimizer.ReplaceUpdateFieldsExpression"}; }
public:
    ReplaceUpdateFieldsExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)) {}
    Ptr apply(const Ptr &) const override;
};
} // namespace cspark::catalyst
