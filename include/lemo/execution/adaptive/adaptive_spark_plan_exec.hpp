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

// C++ adaptation of Spark 4.0.1 AdaptiveSparkPlanExec.scala:223-234,531-728,863-870,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/adaptive/adaptive_execution_context.hpp"
#include "lemo/execution/adaptive/query_stage_id_generator.hpp"
#include "lemo/execution/adaptive/broadcast_query_stage_exec.hpp"
#include "lemo/execution/adaptive/result_query_stage_exec.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
namespace lemo::execution::adaptive {
// Incremental translation of the source controller, not an executable fallback.
// Stage optimization/post-creation rules, native runtime binding and execution
// remain required abstract dependencies. No default controller is installed.
class AdaptiveSparkPlanExec : public LeafExecNode {
public:
    inline static const catalyst::TreeNodeTag<catalyst::LogicalPlan::Ptr> TEMP_LOGICAL_PLAN_TAG{"temp_logical_plan"};
    SparkPlan::Ptr input_plan() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    AdaptiveExecutionContext::Ptr context() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    Attributes output() const override { return input_plan()->output(); }
    bool supports_columnar() const override { return fields_.get<3>(); }
    std::string node_name() const override { return "AdaptiveSparkPlan"; }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    struct BaseGCArgs {
        LeafExecNode::GCBase base;
        std::tuple<cppgc::Member<const SparkPlan>, cppgc::Member<const AdaptiveExecutionContext>,
            cppgc::Member<const QueryStageIdGenerator>, bool> fields;
    };
    static BaseGCArgs prepare_base(PlanningOwnerAccess &, SparkPlan::Ptr, AdaptiveExecutionContext::Ptr,
        QueryStageIdGenerator::Ptr, bool supports_columnar = false);
    AdaptiveSparkPlanExec(PlanningOwnerAccess &access, BaseGCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    struct CreateStageResult {
        SparkPlan::Ptr new_plan;
        bool all_child_stages_materialized;
        std::vector<PlanningBorrow<const QueryStageExec>> new_stages;
    };
    CreateStageResult create_query_stages(ResultQueryStageExec::Handler, SparkPlan::Ptr, bool first_run) const;
    CreateStageResult create_non_result_query_stages(SparkPlan::Ptr) const;
    PlanningBorrow<const QueryStageExec> new_query_stage(SparkPlan::Ptr) const;
    PlanningBorrow<const ResultQueryStageExec> new_result_query_stage(ResultQueryStageExec::Handler, SparkPlan::Ptr) const;
    PlanningBorrow<const ExchangeQueryStageExec> reuse_query_stage(
        PlanningBorrow<const ExchangeQueryStageExec>, PlanningBorrow<const exchange::Exchange>) const;
    static void set_logical_link_for_new_query_stage(PlanningBorrow<const QueryStageExec>, SparkPlan::Ptr);
    static void assert_stage_not_failed(PlanningBorrow<const QueryStageExec>);
    // Source optimizeQueryStage implementation and required rule/post-stage dependencies. No identity
    // implementations stand in for the unported source rules or JVM codegen.
    virtual SparkPlan::Ptr optimize_query_stage(SparkPlan::Ptr, bool is_final_stage) const;
    using PhysicalRules = std::vector<PlanningBorrow<const catalyst::Rule<SparkPlan>>>;
    // Return the retained source val assembled at controller construction:
    // the complete default list + Session extensions, never a reduced default.
    // Its production assembly remains a required dependency of this slice.
    virtual PhysicalRules query_stage_optimizer_rules() const = 0;
    virtual std::optional<PlanningBorrow<const catalyst::Distribution>> required_distribution() const = 0;
    virtual SparkPlan::Ptr apply_post_stage_creation_rules(SparkPlan::Ptr, bool outputs_columnar) const = 0;
    struct ShuffleStageRuntime { NativeShuffleRuntime runtime; MaterializationOutcome::Ptr outcome; };
    struct BroadcastStageRuntime { NativeBroadcastRuntime runtime; MaterializationOutcome::Ptr outcome; };
    // Only native runtime/outcome provenance is adapted here. Actual Stage
    // construction, IDs, canonical plans and logical links remain source-owned.
    virtual ShuffleStageRuntime shuffle_stage_runtime(PlanningBorrow<const exchange::ShuffleExchangeLike>) const = 0;
    virtual BroadcastStageRuntime broadcast_stage_runtime(PlanningBorrow<const exchange::BroadcastExchangeLike>) const = 0;
    Ptr do_canonicalize() const override { return input_plan()->canonicalized(); }
    Expressions expression_arguments() const override { return {}; }
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override { return input_plan()->hash_code(); }
private:
    QueryStageIdGenerator::Ptr stage_ids() const { return catalyst::CurrentAccess::get().local(fields_.get<2>()); }
    catalyst::PlanningFields<cppgc::Member<const SparkPlan>, cppgc::Member<const AdaptiveExecutionContext>,
        cppgc::Member<const QueryStageIdGenerator>, bool> fields_;
};
} // namespace lemo::execution::adaptive
