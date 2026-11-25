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
// Spark 4.0.1 PlanAdaptiveDynamicPruningFilters.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/adaptive/adaptive_spark_plan_exec.hpp"
namespace lemo::execution::adaptive {
class PlanAdaptiveDynamicPruningFilters final : public catalyst::Rule<SparkPlan> {
    struct GCArgs { cppgc::Member<const AdaptiveSparkPlanExec> root; };
    friend struct catalyst::NodeFactory<PlanAdaptiveDynamicPruningFilters>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const AdaptiveSparkPlanExec> root) {
        if (!root) throw std::invalid_argument("adaptive DPP requires its actual root controller");
        return {access.member(root)};
    }
public:
    PlanAdaptiveDynamicPruningFilters(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "org.apache.spark.sql.execution.adaptive.PlanAdaptiveDynamicPruningFilters"), root_(args.root) {}
    sql::internal::SQLConf::Ptr conf() const override;
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *v) const override { Rule<SparkPlan>::Trace(v); v->Trace(root_); }
private:
    PlanningBorrow<const AdaptiveSparkPlanExec> root() const { return catalyst::CurrentAccess::get().local(root_); }
    static bool can_reuse(SparkPlan::Ptr, SparkPlan::Ptr);
    cppgc::Member<const AdaptiveSparkPlanExec> root_;
};
} // namespace lemo::execution::adaptive
