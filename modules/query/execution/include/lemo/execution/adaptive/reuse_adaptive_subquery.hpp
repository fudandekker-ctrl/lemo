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

// Spark 4.0.1 ReuseAdaptiveSubquery.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/adaptive/adaptive_execution_context.hpp"
#include "lemo/catalyst/rules/rule.hpp"
namespace lemo::execution::adaptive {
class ReuseAdaptiveSubquery final : public catalyst::Rule<SparkPlan> {
    struct GCArgs {
        std::string name;
        std::tuple<cppgc::Member<const AdaptiveExecutionContext>> fields;
    };
    friend struct catalyst::NodeFactory<ReuseAdaptiveSubquery>;
    static GCArgs prepare(PlanningOwnerAccess &access, AdaptiveExecutionContext::Ptr context) {
        if (!context) throw std::invalid_argument("adaptive subquery reuse requires the shared query context");
        return {"org.apache.spark.sql.execution.adaptive.ReuseAdaptiveSubquery", {access.member(context)}};
    }
public:
    ReuseAdaptiveSubquery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<SparkPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    catalyst::PlanningFields<cppgc::Member<const AdaptiveExecutionContext>> fields_;
};
} // namespace lemo::execution::adaptive
