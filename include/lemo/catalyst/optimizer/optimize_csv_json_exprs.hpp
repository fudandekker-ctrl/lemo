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
#include "lemo/catalyst/expressions/format_expressions.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/rules/rule.hpp"
namespace lemo::catalyst {
class FormatOptimizerBackend : public execution::PlanningHeapObject {
protected:
    explicit FormatOptimizerBackend(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual PlanningBorrow<const FormatExpression> bind(const PlanningBorrow<const FormatExpression> &) const = 0;
    virtual PlanningBorrow<const CreateNamedStruct> bind_struct(const PlanningBorrow<const CreateNamedStruct> &) const = 0;
};
class OptimizeCsvJsonExprs final : public Rule<LogicalPlan> {
    struct GCArgs { std::string name; std::tuple<cppgc::Member<const FormatOptimizerBackend>> fields; };
    friend struct NodeFactory<OptimizeCsvJsonExprs>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const FormatOptimizerBackend> backend = {}) {
        return {"org.apache.spark.sql.catalyst.optimizer.OptimizeCsvJsonExprs", {access.member(backend)}};
    }
public:
    OptimizeCsvJsonExprs(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { Rule<LogicalPlan>::Trace(v); fields_.Trace(v); }
    Ptr apply(const Ptr &) const override;
private:
    Expression::Ptr json_optimization(const Expression::Ptr &) const;
    Expression::Ptr csv_optimization(const Expression::Ptr &, const std::string &) const;
    PlanningBorrow<const FormatExpression> bind(const PlanningBorrow<const FormatExpression> &) const;
    PlanningBorrow<const FormatOptimizerBackend> backend() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const FormatOptimizerBackend>> fields_;
};
} // namespace lemo::catalyst
