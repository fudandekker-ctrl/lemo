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
// C++ adaptation of Spark 4.0.1 AdaptiveRulesHolder.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/rules/rule.hpp"
namespace lemo::execution::adaptive {
// Session extension rules only. Empty extensions never replace default rules.
class AdaptiveRulesHolder final : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const AdaptiveRulesHolder>;
    using PhysicalRules = std::vector<PlanningBorrow<const catalyst::Rule<SparkPlan>>>;
    using LogicalRules = std::vector<PlanningBorrow<const catalyst::Rule<catalyst::LogicalPlan>>>;
private:
    using Physical = catalyst::FieldCodec<PhysicalRules>::Stored;
    using Logical = catalyst::FieldCodec<LogicalRules>::Stored;
    struct GCArgs { std::tuple<Physical, Logical, Physical, Physical> fields; };
    friend struct catalyst::NodeFactory<AdaptiveRulesHolder>;
    static GCArgs prepare(PlanningOwnerAccess &, PhysicalRules = {}, LogicalRules = {}, PhysicalRules = {}, PhysicalRules = {});
public:
    AdaptiveRulesHolder(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    PhysicalRules query_stage_prep_rules() const;
    LogicalRules runtime_optimizer_rules() const;
    PhysicalRules query_stage_optimizer_rules() const;
    PhysicalRules query_post_planner_strategy_rules() const;
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    catalyst::PlanningFields<Physical, Logical, Physical, Physical> fields_;
};
} // namespace lemo::execution::adaptive
