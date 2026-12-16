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

// C++ adaptation of Spark 4.0.1 AdaptiveSparkPlanExec.scala:205-405,531-728,759-844,863-870,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/adaptive/adaptive_execution_context.hpp"
#include "lemo/execution/adaptive/query_stage_id_generator.hpp"
#include "lemo/execution/adaptive/broadcast_query_stage_exec.hpp"
#include "lemo/execution/adaptive/result_query_stage_exec.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/execution/adaptive/aqe_optimizer.hpp"
#include "lemo/execution/adaptive/cost_evaluator.hpp"
#include "lemo/execution/adaptive/stage_materialization_event.hpp"
#include "lemo/execution/adaptive/adaptive_rules_holder.hpp"
namespace lemo::execution::adaptive {
class AQEShuffleReadExec;
// Incremental translation of the source controller, not an executable fallback.
// Post-creation/preprocessing rules, native runtime binding and execution
// remain required abstract dependencies. No default controller is installed.
class AdaptiveSparkPlanExec : public LeafExecNode {
    using StoredHandler = catalyst::FieldCodec<ResultQueryStageExec::Handler>::Stored;
public:
    using PhysicalRules = std::vector<PlanningBorrow<const catalyst::Rule<SparkPlan>>>;
    static SparkPlan::Ptr apply_physical_rules(SparkPlan::Ptr, const PhysicalRules &,
        catalyst::PlanChangeLogger<SparkPlan> *logger = nullptr, const std::string &batch = {});
    // Complete initial AQE physical preparation before native RDD lowering.
    // Runtime Stage optimization and re-planning retain their own source turns.
    static SparkPlan::Ptr prepare_initial_physical_plan(QueryExecutionSession::Ptr,
        SparkPlan::Ptr, bool is_subquery = false);
    inline static const catalyst::TreeNodeTag<catalyst::LogicalPlan::Ptr> TEMP_LOGICAL_PLAN_TAG{"temp_logical_plan"};
    SparkPlan::Ptr input_plan() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    AdaptiveExecutionContext::Ptr context() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    SparkPlan::Ptr executed_plan() const { return catalyst::CurrentAccess::get().local(fields_.get<4>()); }
    std::vector<AnyPtr> inner_children() const override {
        auto access = catalyst::CurrentAccess::get();
        auto initial = action_fields_.get<1>() ? access.local(action_fields_.get<1>()) : input_plan();
        auto current = executed_plan();
        return current->fast_equals(*initial) ? std::vector<AnyPtr>{current} : std::vector<AnyPtr>{current, initial};
    }
    bool is_final_plan() const { return is_final_plan_; }
    void reset_metrics() const override;
    bool is_subquery() const { return is_subquery_; }
    PlanningBorrow<const AdaptiveSparkPlanExec> with_input_plan(SparkPlan::Ptr) const;
    PlanningBorrow<const AdaptiveSparkPlanExec> with_supports_columnar(bool) const;
    struct ActionProgress {
        // Owner-local views. An external completion adapter must export roots
        // before retaining submissions beyond this planning frame.
        std::vector<StageMaterializationSubmission::Ptr> submissions;
        std::optional<NativeMaterializationResult> result;
        bool completed() const { return result.has_value(); }
    };
    // Source withFinalPlanUpdate split at its blocking queue wait. Callers
    // deliver actual completions on this owner, then resume this same action.
    // No readiness polling, second planner, or implicit Stage publication.
    ActionProgress begin_final_plan_update(ResultQueryStageExec::Handler) const;
    ActionProgress advance_final_plan_update() const;
    Attributes output() const override { return input_plan()->output(); }
    bool supports_columnar() const override { return fields_.get<3>(); }
    std::string node_name() const override { return "AdaptiveSparkPlan"; }
    void Trace(cppgc::Visitor *visitor) const override {
        LeafExecNode::Trace(visitor); fields_.Trace(visitor); action_fields_.Trace(visitor); assembly_fields_.Trace(visitor); pending_replan_.Trace(visitor); visitor->Trace(installed_replan_logical_);
        for (auto rule : preparation_rules_) visitor->Trace(rule);
        for (auto rule : optimizer_rules_) visitor->Trace(rule);
        for (auto outcome : retired_shuffle_outcomes_) visitor->Trace(outcome);
        for (auto plan : restored_reuse_plans_) visitor->Trace(plan);
    }
protected:
    friend class InsertAdaptiveSparkPlan;
    struct BaseGCArgs {
        LeafExecNode::GCBase base;
        std::tuple<cppgc::Member<const SparkPlan>, cppgc::Member<const AdaptiveExecutionContext>,
            cppgc::Member<const QueryStageIdGenerator>, bool, cppgc::Member<const SparkPlan>,
            cppgc::Member<const catalyst::LogicalPlan>, std::vector<cppgc::Member<const QueryStageExec>>,cppgc::Member<const StageMaterializationQueue>> fields;
        bool is_subquery = false;
    };
    static BaseGCArgs prepare_base(PlanningOwnerAccess &, SparkPlan::Ptr, AdaptiveExecutionContext::Ptr,
        QueryStageIdGenerator::Ptr, bool supports_columnar = false, bool is_subquery = false);
    QueryStageIdGenerator::Ptr source_stage_ids() const { return stage_ids(); }
    AdaptiveSparkPlanExec(PlanningOwnerAccess &access, BaseGCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)), is_subquery_(args.is_subquery) {}
    struct CreateStageResult {
        SparkPlan::Ptr new_plan;
        bool all_child_stages_materialized;
        std::vector<PlanningBorrow<const QueryStageExec>> new_stages;
    };
    CreateStageResult create_query_stages(ResultQueryStageExec::Handler, SparkPlan::Ptr, bool first_run) const;
    CreateStageResult create_non_result_query_stages(SparkPlan::Ptr) const;
    PlanningBorrow<const QueryStageExec> new_query_stage(SparkPlan::Ptr) const;
    virtual TableCacheQueryStageExec::Handler table_cache_materialization_handler() const { return {}; }
    PlanningBorrow<const ResultQueryStageExec> new_result_query_stage(ResultQueryStageExec::Handler, SparkPlan::Ptr) const;
    // Native installation barrier: the optimized PP is provisional until the
    // existing Coordinator admits its EP. Default source execution is unchanged.
    virtual bool defer_result_stage(SparkPlan::Ptr, SparkPlan::Ptr) const { return false; }
    virtual bool defer_shuffle_stage(SparkPlan::Ptr, SparkPlan::Ptr) const { return false; }
    virtual bool defer_reoptimized_plan(SparkPlan::Ptr) const { return false; }
    enum class StageReuseSelection { Reuse, Create, Defer };
    virtual StageReuseSelection select_stage_reuse(PlanningBorrow<const ExchangeQueryStageExec>,
        PlanningBorrow<const exchange::Exchange>) const { return StageReuseSelection::Reuse; }
    // Native cache selection can require graph admission without another cost
    // comparison. It preserves the current LP and uses the original PP receipt.
    void defer_stage_reuse_plan(SparkPlan::Ptr plan) const {
        if (!plan || pending_reoptimized_plan() || !current_logical_plan())
            throw std::logic_error("source Stage reuse requires one current logical/physical proposal");
        auto access = catalyst::CurrentAccess::get();
        pending_replan_.get<0>() = access.member(plan);
        pending_replan_.get<1>() = access.member(current_logical_plan());
        pending_reuse_preserves_stages_ = true;
    }
    // Async native admission splits source createQueryStages into owner turns.
    // Its completion queue must not start another replan during that split.
    virtual bool awaiting_plan_admission() const { return bool(pending_reoptimized_plan()); }
    SparkPlan::Ptr pending_reoptimized_plan() const { return catalyst::CurrentAccess::get().local(pending_replan_.get<0>()); }
    catalyst::LogicalPlan::Ptr pending_reoptimized_logical_plan() const { return catalyst::CurrentAccess::get().local(pending_replan_.get<1>()); }
    template<class Function> decltype(auto) with_adaptive_logical_link_scope(Function &&function) const {
        auto logical = pending_reoptimized_logical_plan();
        if (!logical) logical = current_logical_plan();
        std::optional<SparkPlan::AdaptiveLogicalLinkScope> links;
        if (logical) links.emplace(logical, catalyst::CurrentAccess::get().local(installed_replan_logical_));
        return std::forward<Function>(function)();
    }
    ActionProgress resume_reoptimized_plan(bool installed) const;
    void bind_reoptimized_plan(SparkPlan::Ptr plan) const {
        auto pending = pending_reoptimized_plan();
        if (!pending || !plan || !pending->fast_equals(*plan))
            throw std::logic_error("native replan binding changed the source candidate");
        pending_replan_.get<0>() = catalyst::CurrentAccess::get().member(plan);
    }
    void discard_reoptimized_plan() const {
        pending_replan_.get<0>() = nullptr; pending_replan_.get<1>() = nullptr;
        pending_reuse_preserves_stages_ = false;
    }
    virtual SparkPlan::Ptr prepared_shuffle_stage(SparkPlan::Ptr) const { return {}; }
    virtual bool can_restore_admitted_read(PlanningBorrow<const AQEShuffleReadExec>) const { return false; }
    ActionProgress resume_prepared_shuffle_stage() const;
    ActionProgress resume_prepared_result_stage(SparkPlan::Ptr prepared, SparkPlan::Ptr logical_source) const;
    PlanningBorrow<const ExchangeQueryStageExec> reuse_query_stage(
        PlanningBorrow<const ExchangeQueryStageExec>, PlanningBorrow<const exchange::Exchange>) const;
    static void set_logical_link_for_new_query_stage(PlanningBorrow<const QueryStageExec>, SparkPlan::Ptr);
    static void assert_stage_not_failed(PlanningBorrow<const QueryStageExec>);
    // Source optimizeQueryStage implementation and required rule/post-stage dependencies. No identity
    // implementations stand in for the unported source rules or JVM codegen.
    virtual SparkPlan::Ptr optimize_query_stage(SparkPlan::Ptr, bool is_final_stage) const;
    using LogicalPtr = catalyst::LogicalPlan::Ptr;
    using StageList = std::vector<PlanningBorrow<const QueryStageExec>>;
    struct ReoptimizedPlan { SparkPlan::Ptr physical; LogicalPtr logical; };
    // These are the source withFinalPlanUpdate locals retained by this same
    // controller for owner-serialized turns, not an external controller.
    void initialize_replanning_state(SparkPlan::Ptr initial_plan) const;
    void record_created_stages(const CreateStageResult &) const;
    LogicalPtr current_logical_plan() const { return catalyst::CurrentAccess::get().local(fields_.get<5>()); }
    StageList stages_to_replace() const;
    LogicalPtr replace_with_query_stages_in_logical_plan(LogicalPtr, const StageList &) const;
    std::optional<ReoptimizedPlan> re_optimize(LogicalPtr) const;
    bool replan_and_adopt() const;
    std::vector<StageMaterializationSubmission::Ptr> materialize_new_stages(const CreateStageResult &) const;
    // Called in the materialization failure boundary, before a native callback
    // can arrive. The source still creates every Stage and Submission.
    virtual void on_stage_submitted(StageMaterializationSubmission::Ptr) const {}
    // Owner-local adaptation for native OutputTracker invalidation. Preserve
    // healthy Stage cells and the same action queue; stale events from the
    // retired outcomes cannot publish into the rebuilt graph.
    void retire_shuffle_stages(const std::vector<PlanningBorrow<const ShuffleQueryStageExec>> &) const;
    ActionProgress resume_after_shuffle_invalidation() const;
    // Historical source publications stay immutable while the already-running
    // Result handler's native DAG repairs its fixed ordinary read domain.
    void retire_result_read_outcomes(const std::vector<PlanningBorrow<const ShuffleQueryStageExec>> &) const;
    bool source_action_suspended() const { return action_active_ && !action_turn_active_; }
    bool shuffle_stage_retired(PlanningBorrow<const ShuffleQueryStageExec>) const;
    // Non-blocking owner turn: no event means no state advance. The external
    // completion adapter, not this owner, waits/wakes and dispatches delivery.
    std::optional<CreateStageResult> process_materialization_events(ResultQueryStageExec::Handler) const;
    [[noreturn]] void clean_up_and_throw_exception(const std::vector<catalyst::PlanningFailure::Ptr> &,
        std::optional<int32_t> early_failed_stage) const;
    virtual void log_stage_cancellation_error(SparkPlan::Ptr,const std::exception &) const {}
    // Source finalPlanUpdate lazy notification. Execution-ID/UI adapters can
    // override it; it does not install a physical execution revision.
    virtual void on_final_plan_update() const {}
    // Source case-class copy needs the concrete native controller's providers.
    virtual PlanningBorrow<const AdaptiveSparkPlanExec> copy_with_input_plan(SparkPlan::Ptr) const {
        throw std::logic_error("native adaptive controller copy provider unavailable");
    }
    virtual PlanningBorrow<const AdaptiveSparkPlanExec> copy_with_plan_options(SparkPlan::Ptr input, bool columnar) const {
        if (columnar != supports_columnar())
            throw std::logic_error("native adaptive columnar constructor copy provider unavailable");
        return copy_with_input_plan(input);
    }
    static void set_temp_tag_recursive(SparkPlan::Ptr, LogicalPtr);
    static void clean_up_temp_tags(SparkPlan::Ptr);
    // Required source collaborators. Missing defaults must fail; no empty
    // rule lists stand in for the not-yet-installed complete assembly.
    virtual PlanningBorrow<const AQEOptimizer> replanning_optimizer() const;
    virtual CostEvaluator::Ptr replanning_cost_evaluator() const;
    virtual PlanningBorrow<const SparkPlanner> replanning_planner() const;
    // Return the retained source val assembled at controller construction:
    // the complete default list + Session extensions, never a reduced default.
    // Default preparation and optimizer lists are retained by this controller.
    virtual int32_t runtime_default_parallelism() const { return context()->session()->adaptive_default_parallelism(); }
    virtual PhysicalRules query_stage_optimizer_rules() const;
    virtual bool supports_query_stage_rule_result(SparkPlan::Ptr) const { return true; }
    virtual PhysicalRules query_post_planner_strategy_rules() const;
    virtual PhysicalRules preprocessing_rules() const { throw std::logic_error("AQE preprocessing rules unavailable"); }
    // Native backends may reject an optional physical rewrite with
    // InvalidAQEPlanException before cost adoption or new Stage allocation.
    // Other failures must propagate through the normal action boundary.
    virtual void validate_reoptimized_plan(SparkPlan::Ptr) const {}
    virtual SparkPlan::Ptr exchange_with_child(PlanningBorrow<const exchange::Exchange>, SparkPlan::Ptr) const;
    virtual PhysicalRules query_stage_preparation_rules() const;
    virtual bool initial_input_is_lowered() const { return false; }
    virtual void log_replanning_rejection(const std::string &, catalyst::AnyTreeNode::AnyPtr) const {}
    virtual std::optional<PlanningBorrow<const catalyst::Distribution>> required_distribution() const;
    virtual SparkPlan::Ptr apply_post_stage_creation_rules(SparkPlan::Ptr, bool outputs_columnar) const = 0;
    struct ShuffleStageRuntime { NativeShuffleRuntime runtime; MaterializationOutcome::Ptr outcome; PlanningRDD::Ptr read_source; };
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
    AdaptiveRulesHolder::Ptr adaptive_extensions() const;
    SparkPlan::Ptr prepare_initial_plan() const;
    ResultQueryStageExec::Handler action_handler() const;
    ActionProgress continue_final_plan_update(const CreateStageResult &) const;
    void release_action_state() const;
    QueryStageIdGenerator::Ptr stage_ids() const { return catalyst::CurrentAccess::get().local(fields_.get<2>()); }
    mutable catalyst::PlanningFields<cppgc::Member<const SparkPlan>, cppgc::Member<const AdaptiveExecutionContext>,
        cppgc::Member<const QueryStageIdGenerator>, bool, cppgc::Member<const SparkPlan>,
        cppgc::Member<const catalyst::LogicalPlan>, std::vector<cppgc::Member<const QueryStageExec>>,cppgc::Member<const StageMaterializationQueue>> fields_;
    // These are the suspended source action's handler and prepared initial
    // plan. All graph edges stay managed across owner turns.
    mutable catalyst::PlanningFields<StoredHandler, cppgc::Member<const SparkPlan>> action_fields_{
        std::tuple<StoredHandler, cppgc::Member<const SparkPlan>>{}};
    mutable bool action_active_ = false;
    mutable catalyst::PlanningFields<cppgc::Member<const SparkPlan>, cppgc::Member<const catalyst::LogicalPlan>> pending_replan_{
        std::tuple<cppgc::Member<const SparkPlan>, cppgc::Member<const catalyst::LogicalPlan>>{}};
    // Identity witness for physical back-links in the installed EP. Recovery
    // may reset the optimizer logical plan without replacing that EP.
    mutable cppgc::Member<const catalyst::LogicalPlan> installed_replan_logical_;
    mutable bool pending_reuse_preserves_stages_ = false;
    mutable bool action_turn_active_ = false;
    mutable bool is_final_plan_ = false;
    mutable bool final_plan_update_done_ = false;
    // Source construction-time vals are initialized on first action, before
    // initial preparation. These caches are per controller, on its one owner.
    mutable catalyst::PlanningFields<cppgc::Member<const AdaptiveRulesHolder>, cppgc::Member<const AQEOptimizer>,
        cppgc::Member<const CostEvaluator>, cppgc::Member<const catalyst::Distribution>> assembly_fields_{
        std::tuple<cppgc::Member<const AdaptiveRulesHolder>, cppgc::Member<const AQEOptimizer>,
            cppgc::Member<const CostEvaluator>, cppgc::Member<const catalyst::Distribution>>{}};
    mutable std::vector<cppgc::Member<const catalyst::Rule<SparkPlan>>> preparation_rules_;
    mutable bool preparation_rules_initialized_ = false;
    mutable std::vector<cppgc::Member<const catalyst::Rule<SparkPlan>>> optimizer_rules_;
    mutable bool optimizer_rules_initialized_ = false;
    mutable bool distribution_initialized_ = false;
    mutable std::vector<cppgc::Member<const MaterializationOutcome>> retired_shuffle_outcomes_;
    mutable std::vector<cppgc::Member<const exchange::ReusedExchangeExec>> restored_reuse_plans_;
    const bool is_subquery_;
};
} // namespace lemo::execution::adaptive
