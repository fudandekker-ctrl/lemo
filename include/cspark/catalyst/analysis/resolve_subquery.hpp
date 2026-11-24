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
#include "cspark/catalyst/expressions/subquery_expression.hpp"
namespace cspark::catalyst {
class ResolveSubquery final : public Rule<LogicalPlan> {
public:
    // Analyzer owns this invocation: run its full rule batches without resetting
    // AnalysisContext. No second analyzer or recursive CheckAnalysis is created.
    using ExecuteSameContext = PlanningClosure<LogicalPlan::Ptr(const LogicalPlan::Ptr &)>;
private:
    using ExecuteStored = typename FieldCodec<ExecuteSameContext>::Stored;
    struct GCArgs { std::string name; std::tuple<ExecuteStored> fields; };
    friend struct NodeFactory<ResolveSubquery>;
    static GCArgs prepare(PlanningOwnerAccess &access, ExecuteSameContext execute) {
        auto name = std::string("org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveSubquery");
        if (!execute) throw std::invalid_argument("ResolveSubquery requires Analyzer executeSameContext");
        return {std::move(name), {FieldCodec<ExecuteSameContext>::store(access, std::move(execute))}};
    }
public:
    ResolveSubquery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    using Subquery = SubqueryExpression<LogicalPlan>;
    using Rebuild = std::function<PlanningBorrow<const Subquery>(const Ptr &, const Expression::Children &)>;
    PlanningBorrow<const Subquery> resolve_sub_query(const PlanningBorrow<const Subquery> &, const Ptr &, const Rebuild &) const;
    Ptr resolve_sub_queries(const Ptr &, const Ptr &) const;
    ExecuteSameContext execute_same_context() const { auto access = CurrentAccess::get(); return FieldRead<ExecuteStored>::read(access, fields_.get<0>()); }
    PlanningFields<ExecuteStored> fields_;
};
} // namespace cspark::catalyst
