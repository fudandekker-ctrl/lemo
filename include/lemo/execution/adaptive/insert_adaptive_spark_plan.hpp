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
// Apache Spark 4.0.1 InsertAdaptiveSparkPlan.scala, commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/adaptive/adaptive_spark_plan_exec.hpp"
#include "lemo/execution/adaptive/plan_adaptive_subqueries.hpp"

namespace lemo::execution::adaptive {
// Only the source fallback catches this type. Native exceptions do not retain
// managed graph references; the diagnostic is captured before leaving its frame.
class SubqueryAdaptiveNotSupportedException final : public std::runtime_error {
public:
    explicit SubqueryAdaptiveNotSupportedException(catalyst::LogicalPlan::Ptr plan)
        : std::runtime_error(plan->tree_string()) {}
};
class InsertAdaptiveSparkPlan final : public catalyst::Rule<SparkPlan> {
public:
    using Rules = std::vector<PlanningBorrow<const catalyst::Rule<SparkPlan>>>;
    // The source constructor's JVM-local runtime is supplied by the existing
    // concrete native host. This factory neither installs EPs nor selects outputs.
    using Factory = catalyst::PlanningClosure<PlanningBorrow<const AdaptiveSparkPlanExec>(
        SparkPlan::Ptr, AdaptiveExecutionContext::Ptr, Rules, bool)>;
    using Log = catalyst::PlanningClosure<void(std::string)>;
private:
    using StoredFactory = catalyst::FieldCodec<Factory>::Stored;
    using StoredLog = catalyst::FieldCodec<Log>::Stored;
    struct GCArgs {
        std::tuple<cppgc::Member<const AdaptiveExecutionContext>, StoredFactory, StoredLog> fields;
    };
    friend struct catalyst::NodeFactory<InsertAdaptiveSparkPlan>;
    static GCArgs prepare(PlanningOwnerAccess &, AdaptiveExecutionContext::Ptr, Factory, Log = {});
public:
    InsertAdaptiveSparkPlan(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "org.apache.spark.sql.execution.adaptive.InsertAdaptiveSparkPlan"), fields_(std::move(args.fields)) {}
    Ptr apply(const Ptr &plan) const override { return apply_internal(plan, false); }
    SparkPlan::Ptr compile_subquery(catalyst::LogicalPlan::Ptr) const;
    void Trace(cppgc::Visitor *visitor) const override { Rule<SparkPlan>::Trace(visitor); fields_.Trace(visitor); }
private:
    AdaptiveExecutionContext::Ptr context() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    Ptr apply_internal(Ptr, bool) const;
    bool should_apply_aqe(Ptr, bool) const;
    bool support_adaptive(Ptr) const;
    static bool sanity_check(Ptr);
    PlanAdaptiveSubqueries::SubqueryMap build_subquery_map(Ptr) const;
    static void verify_adaptive_plan(Ptr, catalyst::LogicalPlan::Ptr);
    catalyst::PlanningFields<cppgc::Member<const AdaptiveExecutionContext>, StoredFactory, StoredLog> fields_;
};
} // namespace lemo::execution::adaptive
