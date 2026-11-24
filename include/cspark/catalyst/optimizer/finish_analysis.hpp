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
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/optimizer/finish_analysis_services.hpp"
#include "cspark/catalyst/optimizer/compute_current_time.hpp"
#include "cspark/catalyst/optimizer/special_datetime_values.hpp"
#include "cspark/catalyst/analysis/inline_table_backend.hpp"
#include "cspark/catalyst/expressions/map_sort.hpp"
#include "cspark/catalyst/expressions/collation_key.hpp"
#include "cspark/catalyst/plans/logical/as_of_join.hpp"
#include "cspark/catalyst/plans/logical/hints.hpp"
namespace cspark::catalyst {
// Optimizer.scala:308–343. Fixed real 17-rule fold followed by explicit
// Subquery.fromExpression recursion. This is not the default Optimizer.
class Optimizer::FinishAnalysis final : public Rule<LogicalPlan> {
public:
private:
    struct GCArgs { std::string name; std::tuple<cppgc::Member<const HintErrorHandler>, std::vector<cppgc::Member<const Rule<LogicalPlan>>>> fields; };
    friend struct NodeFactory<FinishAnalysis>;
    static GCArgs prepare(PlanningOwnerAccess &, const Optimizer &, FinishAnalysisServices);
public:
    FinishAnalysis(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    auto rules() const { return member_view(fields_.get<1>()); }
    PlanningFields<cppgc::Member<const HintErrorHandler>, std::vector<cppgc::Member<const Rule<LogicalPlan>>>> fields_;
};
} // namespace cspark::catalyst
