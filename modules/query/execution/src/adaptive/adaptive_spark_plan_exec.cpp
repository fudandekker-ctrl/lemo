#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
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

#include "lemo/execution/adaptive/adaptive_planning_trace.hpp"
#include "lemo/execution/adaptive/adaptive_spark_plan_exec.hpp"
#include <functional>
#include <algorithm>
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_rule.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/adaptive/logical_query_stage.hpp"
#include "lemo/execution/adaptive/invalid_aqe_plan_exception.hpp"
#include "lemo/execution/adaptive/stage_materialization_exception.hpp"
#include "lemo/execution/adaptive/aqe_utils.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/reuse/reuse_exchange_and_subquery.hpp"
#include "lemo/execution/remove_redundant_projects.hpp"
#include "lemo/execution/insert_sort_for_limit_and_offset.hpp"
#include "lemo/execution/replace_hash_with_sort_agg.hpp"
#include "lemo/execution/remove_redundant_sorts.hpp"
#include "lemo/execution/remove_redundant_window_group_limits.hpp"
#include "lemo/execution/adaptive/validate_spark_plan.hpp"
#include "lemo/execution/adaptive/optimize_skewed_join.hpp"
#include "lemo/execution/adaptive/plan_adaptive_dynamic_pruning_filters.hpp"
#include "lemo/execution/adaptive/reuse_adaptive_subquery.hpp"
#include "lemo/execution/adaptive/optimize_skew_in_rebalance_partitions.hpp"
#include "lemo/execution/adaptive/coalesce_shuffle_partitions.hpp"
#include "lemo/execution/adaptive/optimize_shuffle_with_local_read.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
namespace lemo::execution::adaptive {
void AdaptiveSparkPlanExec::reset_metrics() const {
    for (const auto &metric : metrics()) metric.second->reset();
    executed_plan()->reset_metrics();
}
SparkPlan::Ptr AdaptiveSparkPlanExec::apply_physical_rules(SparkPlan::Ptr plan, const PhysicalRules &rules,
        catalyst::PlanChangeLogger<SparkPlan> *logger, const std::string &batch) {
    if (!plan) throw std::invalid_argument("adaptive physical rules require a plan");
    const auto initial = plan;
    for (auto rule : rules) {
        if (!rule) throw std::invalid_argument("null adaptive physical rule");
        auto result = rule->apply(plan);
        if (!result) throw std::logic_error("adaptive physical rule returned no plan");
        if (logger) logger->log_rule(rule->rule_name(), plan, result);
        plan = result;
    }
    if (logger) logger->log_batch(batch, initial, plan);
    return plan;
}

namespace c = catalyst;
PlanningBorrow<const AdaptiveSparkPlanExec> AdaptiveSparkPlanExec::with_input_plan(SparkPlan::Ptr input) const {
    if (!input) throw std::invalid_argument("adaptive copy requires an input plan");
    auto next = copy_with_input_plan(input);
    if (!next || next == local_self<AdaptiveSparkPlanExec>() || next->input_plan() != input ||
            next->context() != context() || next->is_subquery_ != is_subquery_ ||
            next->supports_columnar() != supports_columnar() || next->is_final_plan() ||
            next->executed_plan() != input || next->action_active_ || next->action_turn_active_)
        throw std::logic_error("native adaptive copy changed source constructor fields or reused mutable action state");
    next->copy_tags_from(*this);
    return next;
}
PlanningBorrow<const AdaptiveSparkPlanExec> AdaptiveSparkPlanExec::with_supports_columnar(bool columnar) const {
    const auto next = copy_with_plan_options(input_plan(), columnar);
    if (!next || next == local_self<AdaptiveSparkPlanExec>() || next->input_plan() != input_plan() ||
            next->context() != context() || next->is_subquery_ != is_subquery_ ||
            next->supports_columnar() != columnar || next->is_final_plan() ||
            next->executed_plan() != input_plan() || next->action_active_ || next->action_turn_active_)
        throw std::logic_error("native adaptive columnar copy changed constructor identity or reused action state");
    next->copy_tags_from(*this);
    return next;
}
AdaptiveSparkPlanExec::PhysicalRules AdaptiveSparkPlanExec::query_stage_optimizer_rules() const {
    auto access = c::CurrentAccess::get();
    if (!optimizer_rules_initialized_) {
        auto active = context()->session()->activate_query();
        const auto session = context()->session();
        using Captures = std::tuple<PlanningBorrow<const AdaptiveSparkPlanExec>>;
        auto parallelism = CoalesceShufflePartitions::DefaultParallelism::make(access, Captures{local_self<AdaptiveSparkPlanExec>()},
            +[](PlanningOwnerAccess &, const Captures &captures) { return std::get<0>(captures)->runtime_default_parallelism(); });
        PhysicalRules rules{
            c::NodeFactory<PlanAdaptiveDynamicPruningFilters>::make(access, local_self<AdaptiveSparkPlanExec>()),
            c::NodeFactory<ReuseAdaptiveSubquery>::make(access, context()),
            c::NodeFactory<OptimizeSkewInRebalancePartitions>::make(access),
            c::NodeFactory<CoalesceShufflePartitions>::make(access, session, parallelism),
            c::NodeFactory<OptimizeShuffleWithLocalRead>::make(access)};
        const auto extensions = adaptive_extensions()->query_stage_optimizer_rules();
        rules.insert(rules.end(), extensions.begin(), extensions.end());
        std::vector<cppgc::Member<const c::Rule<SparkPlan>>> stored;
        for (auto rule : rules) {
            if (!rule) throw std::logic_error("null AQE stage optimizer extension");
            stored.push_back(access.member(rule));
        }
        optimizer_rules_ = std::move(stored); optimizer_rules_initialized_ = true;
    }
    PhysicalRules result;
    for (auto rule : optimizer_rules_) result.push_back(access.local(rule));
    return result;
}
AdaptiveRulesHolder::Ptr AdaptiveSparkPlanExec::adaptive_extensions() const {
    auto access = c::CurrentAccess::get();
    if (!assembly_fields_.get<0>()) {
        auto holder = context()->session()->adaptive_rules_holder();
        if (!holder) throw std::logic_error("AQE Session returned no adaptive extension holder");
        assembly_fields_.get<0>() = access.member(holder);
    }
    return access.local(assembly_fields_.get<0>());
}
PlanningBorrow<const AQEOptimizer> AdaptiveSparkPlanExec::replanning_optimizer() const {
    auto access = c::CurrentAccess::get();
    if (!assembly_fields_.get<1>()) {
        auto active = context()->session()->activate_query();
        auto conf = std::const_pointer_cast<sql::internal::SQLConf>(context()->session()->sql_conf());
        auto optimizer = c::NodeFactory<AQEOptimizer>::make(access, c::NativeSQLConfLease::acquire(conf),
            context()->session()->adaptive_optimizer_inputs(), adaptive_extensions()->runtime_optimizer_rules());
        assembly_fields_.get<1>() = access.member(optimizer);
    }
    return access.local(assembly_fields_.get<1>());
}
CostEvaluator::Ptr AdaptiveSparkPlanExec::replanning_cost_evaluator() const {
    auto access = c::CurrentAccess::get();
    if (!assembly_fields_.get<2>()) {
        auto active = context()->session()->activate_query();
        const auto conf = context()->session()->sql_conf();
        CostEvaluator::Ptr evaluator;
        if (auto name = conf->adaptive_custom_cost_evaluator_class())
            evaluator = CostEvaluator::instantiate(*name, context()->session());
        else evaluator = c::NodeFactory<SimpleCostEvaluator>::make(access, conf->adaptive_force_optimize_skewed_join());
        if (!evaluator) throw std::logic_error("AQE Session returned no configured cost evaluator");
        assembly_fields_.get<2>() = access.member(evaluator);
    }
    return access.local(assembly_fields_.get<2>());
}
AdaptiveSparkPlanExec::PhysicalRules AdaptiveSparkPlanExec::query_post_planner_strategy_rules() const {
    return adaptive_extensions()->query_post_planner_strategy_rules();
}
std::optional<PlanningBorrow<const c::Distribution>> AdaptiveSparkPlanExec::required_distribution() const {
    auto access = c::CurrentAccess::get();
    if (!distribution_initialized_) {
        auto active = context()->session()->activate_query();
        auto required = is_subquery_ ? std::optional<PlanningBorrow<const c::Distribution>>(
            c::NodeFactory<c::UnspecifiedDistribution>::make(access)) : AQEUtils::get_required_distribution(input_plan());
        assembly_fields_.get<3>() = access.member(required ? *required : PlanningBorrow<const c::Distribution>{});
        distribution_initialized_ = true;
    }
    if (!assembly_fields_.get<3>()) return {};
    return access.local(assembly_fields_.get<3>());
}
namespace {
AdaptiveSparkPlanExec::PhysicalRules stage_preparation_rules(QueryExecutionSession::Ptr session,
        std::optional<PlanningBorrow<const c::Distribution>> required) {
    auto access = c::CurrentAccess::get();
    const auto conf = session->sql_conf();
    const auto native = session->native_batch_preparation_options();
    // Reuse the resolved native profile; ordinary Spark Sessions read SQLConf.
    exchange::EnsureRequirementsOptions options;
    if (native) options = native->requirements;
    else {
        options.num_shuffle_partitions = conf->num_shuffle_partitions();
        options.default_num_shuffle_partitions = conf->default_num_shuffle_partitions();
        options.max_single_partition_bytes = conf->max_single_partition_bytes();
        options.shuffle_spec.require_all_cluster_keys_for_co_partition = conf->require_all_cluster_keys_for_co_partition();
    }
    auto ensure = c::NodeFactory<exchange::EnsureRequirements>::make(access, required.has_value() && (!native || native->optimize_out_repartition),
        required ? *required : PlanningBorrow<const c::Distribution>{}, options);
    AdaptiveSparkPlanExec::PhysicalRules rules{
        c::NodeFactory<RemoveRedundantProjects>::make(access, native ? std::optional<bool>(native->remove_redundant_projects) : std::nullopt), ensure,
        c::NodeFactory<InsertSortForLimitAndOffset>::make(access, native ? std::optional<bool>(native->ordering_aware_limit_offset) : std::nullopt),
        c::NodeFactory<ValidateSparkPlan>::make(access),
        c::NodeFactory<ReplaceHashWithSortAgg>::make(access, native ? std::optional<bool>(native->replace_hash_with_sort_aggregate) : std::nullopt),
        c::NodeFactory<RemoveRedundantSorts>::make(access, native ? std::optional<bool>(native->remove_redundant_sorts) : std::nullopt),
        c::NodeFactory<RemoveRedundantWindowGroupLimits>::make(access, native ? native->remove_redundant_window_group_limits : true),
        c::NodeFactory<OptimizeSkewedJoin>::make(access, ensure)};
    const auto extensions = session->adaptive_rules_holder()->query_stage_prep_rules();
    rules.insert(rules.end(), extensions.begin(), extensions.end());
    return rules;
}
}
SparkPlan::Ptr AdaptiveSparkPlanExec::prepare_initial_physical_plan(QueryExecutionSession::Ptr session,
        SparkPlan::Ptr input, bool subquery) {
    if (!session || !input) throw std::invalid_argument("initial AQE preparation requires its Session and input");
    auto active = session->activate_query();
    auto access = c::CurrentAccess::get();
    auto required = subquery ? std::optional<PlanningBorrow<const c::Distribution>>(
        c::NodeFactory<c::UnspecifiedDistribution>::make(access)) : AQEUtils::get_required_distribution(input);
    const auto conf = std::const_pointer_cast<sql::internal::SQLConf>(session->sql_conf());
    c::PlanChangeLogger<SparkPlan> logger(c::rule_executor_settings_from_sql_conf(conf).plan_change_log);
    auto initial = apply_physical_rules(input,session->adaptive_rules_holder()->query_post_planner_strategy_rules(),
        &logger,"AQE Query Post Planner Strategy Rules");
    initial = prepare_native_expression_keys(initial);
    auto rules = stage_preparation_rules(session,required);
    if (session->native_batch_preparation_options()) {
        rules.push_back(native_window_frame_preparation());
        rules.push_back(native_window_consumer_preparation());
    }
    initial = prepare_native_shuffle_join_keys(apply_physical_rules(initial,rules,&logger,"AQE Preparations"));
    if (const auto native = session->native_batch_preparation_options())
        validate_native_batch_preparation_output(initial,*native);
    return initial;
}
AdaptiveSparkPlanExec::PhysicalRules AdaptiveSparkPlanExec::query_stage_preparation_rules() const {
    auto access = c::CurrentAccess::get();
    if (!preparation_rules_initialized_) {
        auto active = context()->session()->activate_query();
        const auto rules = stage_preparation_rules(context()->session(),required_distribution());
        std::vector<cppgc::Member<const c::Rule<SparkPlan>>> stored;
        for (auto rule : rules) {
            if (!rule) throw std::logic_error("null AQE stage preparation extension");
            stored.push_back(access.member(rule));
        }
        preparation_rules_ = std::move(stored);
        preparation_rules_initialized_ = true;
    }
    PhysicalRules result;
    for (auto rule : preparation_rules_) result.push_back(access.local(rule));
    return result;
}
SparkPlan::Ptr AdaptiveSparkPlanExec::prepare_initial_plan() const {
    auto access = c::CurrentAccess::get();
    if (action_fields_.get<1>()) return access.local(action_fields_.get<1>());
    if (initial_input_is_lowered()) {
        // Lowering has already signed this prepared graph. Re-running initial
        // tree rewrites here cannot issue replacement execution identities.
        action_fields_.get<1>() = access.member(input_plan());
        return input_plan();
    }
    auto active = context()->session()->activate_query();
    const auto conf = std::const_pointer_cast<sql::internal::SQLConf>(context()->session()->sql_conf());
    c::PlanChangeLogger<SparkPlan> logger(c::rule_executor_settings_from_sql_conf(conf).plan_change_log);
    const auto apply = [&](SparkPlan::Ptr plan, const PhysicalRules &rules, const std::string &batch) {
        const auto initial = plan;
        for (auto rule : rules) {
            if (!rule) throw std::logic_error("null AQE initial physical rule");
            auto next = rule->apply(plan);
            if (!next) throw std::logic_error("AQE initial physical rule returned no plan");
            logger.log_rule(rule->rule_name(), plan, next);
            plan = next;
        }
        logger.log_batch(batch, initial, plan);
        return plan;
    };
    auto initial = apply(input_plan(), query_post_planner_strategy_rules(), "AQE Query Post Planner Strategy Rules");
    initial = prepare_native_expression_keys(initial);
    initial = prepare_native_shuffle_join_keys(apply(initial, query_stage_preparation_rules(), "AQE Preparations"));
    action_fields_.get<1>() = access.member(initial);
    return initial;
}
ResultQueryStageExec::Handler AdaptiveSparkPlanExec::action_handler() const {
    auto access = c::CurrentAccess::get();
    return c::FieldRead<StoredHandler>::read(access, action_fields_.get<0>());
}
void AdaptiveSparkPlanExec::release_action_state() const {
    discard_reoptimized_plan();
    installed_replan_logical_ = nullptr;
    action_fields_.get<0>() = StoredHandler{};
    fields_.get<5>() = nullptr;
    fields_.get<6>().clear();
    fields_.get<7>() = nullptr;
    action_turn_active_ = false;
    action_active_ = false;
}
AdaptiveSparkPlanExec::ActionProgress AdaptiveSparkPlanExec::begin_final_plan_update(
        ResultQueryStageExec::Handler handler) const {
    if (action_active_) throw std::logic_error("AQE final plan action is already active");
    if (!handler) throw std::invalid_argument("AQE final plan action requires its actual result handler");
    auto access = c::CurrentAccess::get();
    auto stored = c::FieldCodec<ResultQueryStageExec::Handler>::store(access, handler);
    action_active_ = true;
    action_turn_active_ = true;
    is_final_plan_ = false;
    action_fields_.get<0>() = std::move(stored);
    try {
        auto active = context()->session()->activate_query();
        // Capture source optimizer/cost/distribution vals before starting any
        // initial physical rule or asynchronous materialization.
        (void)replanning_optimizer();
        (void)required_distribution();
        (void)replanning_cost_evaluator();
        // Only the first action starts from initialPlan. Subsequent actions
        // retain currentPhysicalPlan and create a fresh ResultQueryStage with
        // the new handler, as in the source firstRun branch.
        const bool first_action = !action_fields_.get<1>();
        auto initial = prepare_initial_plan();
        if (first_action) fields_.get<4>() = access.member(initial);
        initialize_replanning_state(executed_plan());
        auto progress = continue_final_plan_update(create_query_stages(handler, executed_plan(), true));
        action_turn_active_ = false;
        return progress;
    } catch (...) {
        release_action_state();
        throw;
    }
}
AdaptiveSparkPlanExec::ActionProgress AdaptiveSparkPlanExec::advance_final_plan_update() const {
    if (!action_active_) throw std::logic_error("AQE final plan action is not active");
    if (action_turn_active_) throw std::logic_error("AQE final plan action cannot reenter its owner turn");
    // Leave all events, including failures, in the original queue. The receipt
    // resumes Stage creation first, then the adapter drains this same queue.
    // No publication/statistics update may start an overlapping candidate.
    if (awaiting_plan_admission()) return {};
    action_turn_active_ = true;
    try {
        auto active = context()->session()->activate_query();
        auto next = process_materialization_events(action_handler());
        auto progress = next ? continue_final_plan_update(*next) : ActionProgress{};
        action_turn_active_ = false;
        return progress;
    } catch (...) {
        release_action_state();
        throw;
    }
}
AdaptiveSparkPlanExec::ActionProgress AdaptiveSparkPlanExec::continue_final_plan_update(
        const CreateStageResult &result) const {
    ActionProgress progress;
    auto next = std::optional<CreateStageResult>(result);
    auto access = c::CurrentAccess::get();
    // Cache selection may suspend a creation traversal before any of its new
    // Stages is submitted. The native receipt must adopt the complete graph.
    while (next && !pending_reoptimized_plan() && !next->all_child_stages_materialized) {
        auto submissions = materialize_new_stages(*next);
        progress.submissions.insert(progress.submissions.end(),submissions.begin(),submissions.end());
        // Completed cache stages enqueue their event during submission, so
        // there need not be a native Job to wake the next action turn.
        const auto cache_event = std::any_of(submissions.begin(),submissions.end(),[&](const auto &submission) {
            return access.cast<const TableCacheQueryStageExec>(submission->stage()) && submission->delivered();
        });
        if (!cache_event || awaiting_plan_admission()) return progress;
        next = process_materialization_events(action_handler());
    }
    if (!next || pending_reoptimized_plan()) return progress;
    auto stage = access.cast<const ResultQueryStageExec>(executed_plan());
    if (!stage || next->new_plan != stage || !stage->is_materialized())
        throw std::logic_error("AQE final plan action requires its materialized Result stage");
    is_final_plan_ = true;
    if (!final_plan_update_done_) {
        on_final_plan_update();
        final_plan_update_done_ = true;
    }
    auto value = stage->take_result();
    release_action_state();
    progress.result = std::move(value);
    return progress;
}
SparkPlan::Ptr AdaptiveSparkPlanExec::optimize_query_stage(SparkPlan::Ptr plan, bool final) const {
    const auto configuration = std::const_pointer_cast<sql::internal::SQLConf>(context()->session()->sql_conf());
    const bool skip_shuffle_read_rules = final && !configuration->adaptive_apply_final_stage_shuffle_optimizations();
    auto rules = query_stage_optimizer_rules();
    if (skip_shuffle_read_rules)
        rules.erase(std::remove_if(rules.begin(), rules.end(), [](const auto &rule) {
            return bool(c::CurrentAccess::get().cast<const AQEShuffleReadRule>(rule));
        }), rules.end());
    c::PlanChangeLogger<SparkPlan> logger(c::rule_executor_settings_from_sql_conf(configuration).plan_change_log);
    auto optimized = plan;
    for (const auto &rule : rules) {
        AdaptivePlanningTrace timing("stage_rule", AdaptivePlanningTrace::enabled() ? rule->rule_name().c_str() : nullptr);
        const auto applied = rule->apply(optimized);
        if (!applied) throw std::logic_error("AQE query stage rule returned no physical plan");
        auto result = applied;
        if (!supports_query_stage_rule_result(applied)) result = optimized;
        if (result == applied && c::CurrentAccess::get().cast<const AQEShuffleReadRule>(rule) && !applied->fast_equals(*optimized)) {
            auto access = c::CurrentAccess::get();
            auto distribution = final ? required_distribution() : std::optional<PlanningBorrow<const c::Distribution>>{};
            const auto required = distribution ? *distribution : PlanningBorrow<const c::Distribution>(c::NodeFactory<c::UnspecifiedDistribution>::make(access));
            if (!exchange::ValidateRequirements::validate(*applied, *required)) result = optimized;
        }
        logger.log_rule(rule->rule_name(), optimized, result);
        optimized = result;
    }
    logger.log_batch("AQE Query Stage Optimization", plan, optimized);
    return optimized;
}
AdaptiveSparkPlanExec::BaseGCArgs AdaptiveSparkPlanExec::prepare_base(PlanningOwnerAccess &access,
        SparkPlan::Ptr input, AdaptiveExecutionContext::Ptr context, QueryStageIdGenerator::Ptr ids, bool columnar, bool subquery) {
    if (!input || !context || !ids) throw std::invalid_argument("AdaptiveSparkPlan requires input, query context and controller Stage IDs");
    return {LeafExecNode::prepare_base(access), {access.member(input), access.member(context), access.member(ids), columnar, access.member(input), {}, {}, {}}, subquery};
}
AdaptiveSparkPlanExec::CreateStageResult AdaptiveSparkPlanExec::create_query_stages(
        ResultQueryStageExec::Handler handler, SparkPlan::Ptr plan, bool first_run) const {
    AdaptivePlanningTrace timing("create_stages");
    auto access = c::CurrentAccess::get();
    std::optional<SparkPlan::AdaptiveLogicalLinkScope> links;
    if (auto logical=current_logical_plan()) links.emplace(logical, access.local(installed_replan_logical_));
    if (!plan) throw std::invalid_argument("AQE stage creation requires a physical plan");
    if (auto result_stage = access.cast<const ResultQueryStageExec>(plan)) {
        assert_stage_not_failed(result_stage);
        if (first_run) {
            auto fresh = c::NodeFactory<ResultQueryStageExec>::make(access, stage_ids()->current_id(), result_stage->plan(), handler);
            stage_ids()->next_id();
            set_logical_link_for_new_query_stage(fresh, result_stage->plan());
            return {fresh, false, {fresh}};
        }
        return {result_stage, result_stage->is_materialized(), {}};
    }
    auto result = create_non_result_query_stages(plan);
    if (result.new_stages.empty() && result.all_child_stages_materialized) {
        auto stage = new_result_query_stage(handler, result.new_plan);
        result.all_child_stages_materialized = false;
        if (stage) {
            result.new_plan = stage;
            result.new_stages.push_back(stage);
        }
    }
    return result;
}
AdaptiveSparkPlanExec::CreateStageResult AdaptiveSparkPlanExec::create_non_result_query_stages(SparkPlan::Ptr plan) const {
    if (!plan) throw std::invalid_argument("AQE stage creation requires a physical plan");
    if (pending_reoptimized_plan()) return {plan,false,{}};
    auto access = c::CurrentAccess::get();
    if (auto exchange_plan = access.cast<const exchange::Exchange>(plan)) {
        // The quick cache lookup deliberately precedes child traversal.
        const auto existing = context()->find_stage(exchange_plan->canonicalized());
        if (existing && context()->session()->sql_conf()->exchange_reuse_enabled()) {
            const auto selection = select_stage_reuse(existing,exchange_plan);
            if (selection == StageReuseSelection::Defer) return {plan,false,{}};
            if (selection == StageReuseSelection::Reuse) {
                auto stage = reuse_query_stage(existing, exchange_plan);
                const bool ready = stage->is_materialized();
                return {stage, ready, ready ? std::vector<PlanningBorrow<const QueryStageExec>>{} :
                    std::vector<PlanningBorrow<const QueryStageExec>>{stage}};
            }
        }
        auto result = create_non_result_query_stages(exchange_plan->child());
        const auto new_plan = exchange_with_child(exchange_plan,result.new_plan);
        if (result.all_child_stages_materialized) {
            auto stage = access.cast<const ExchangeQueryStageExec>(new_query_stage(new_plan));
            if (!stage) return {new_plan,false,{}};
            if (context()->session()->sql_conf()->exchange_reuse_enabled()) {
                const auto cached = context()->cache_stage(stage->plan()->canonicalized(), stage);
                if (cached != stage) {
                    const auto selection = select_stage_reuse(cached,exchange_plan);
                    if (selection == StageReuseSelection::Defer) return {new_plan,false,{}};
                    if (selection == StageReuseSelection::Reuse) stage = reuse_query_stage(cached,exchange_plan);
                }
            }
            const bool ready = stage->is_materialized();
            return {stage, ready, ready ? std::vector<PlanningBorrow<const QueryStageExec>>{} :
                std::vector<PlanningBorrow<const QueryStageExec>>{stage}};
        }
        return {new_plan, false, std::move(result.new_stages)};
    }
    // Only raw ReusedExchange leaves restored by native invalidation enter
    // this branch. Preserve the caller's ExprIds while source reconstruction
    // obtains a new actual Stage/outcome for the underlying Exchange.
    if (auto reused = access.cast<const exchange::ReusedExchangeExec>(plan); reused &&
            std::any_of(restored_reuse_plans_.begin(), restored_reuse_plans_.end(), [&](const auto &value) { return access.local(value) == reused; })) {
        auto result = create_non_result_query_stages(reused->child());
        if (auto stage = access.cast<const ExchangeQueryStageExec>(result.new_plan)) {
            auto next = stage->new_reuse_instance(stage_ids()->next_id(), reused->output());
            set_logical_link_for_new_query_stage(next, reused);
            const bool ready = next->is_materialized();
            return {next, ready, ready ? StageList{} : StageList{next}};
        }
        auto child = access.cast<const exchange::Exchange>(result.new_plan);
        if (!child) throw std::logic_error("native reused Shuffle recovery lost its actual Exchange");
        auto next = c::NodeFactory<exchange::ReusedExchangeExec>::make(access, reused->output(), child);
        next->copy_tags_from(*reused);
        restored_reuse_plans_.push_back(access.member(next));
        return {next, false, std::move(result.new_stages)};
    }
    if (access.cast<const columnar::InMemoryTableScanLike>(plan)) {
        // Source always creates a fresh cache stage, including an already
        // loaded cache. Its real successful future still crosses publication.
        const auto stage = new_query_stage(plan);
        return {stage, false, {stage}};
    }
    if (auto stage = access.cast<const QueryStageExec>(plan)) {
        assert_stage_not_failed(stage);
        return {stage, stage->is_materialized(), {}};
    }
    if (plan->children().empty()) return {plan, true, {}};
    SparkPlan::Children children;
    std::vector<PlanningBorrow<const QueryStageExec>> stages;
    bool ready = true;
    const auto full_join = access.cast<const joins::BroadcastNestedLoopJoinExec>(plan);
    const auto actual_children = plan->children();
    for (size_t i = 0; i < actual_children.size(); ++i) {
        const auto &child = actual_children[i];
        const auto build = full_join && access.cast<const c::FullOuter>(full_join->join_type()) &&
            i == (full_join->build_side() == c::BuildLeft ? 0u : 1u) ?
            access.cast<const exchange::BroadcastExchangeExec>(child) :
            PlanningBorrow<const exchange::BroadcastExchangeExec>{};
        // Full BNLJ numbers its build before sharing it. Prepare the child
        // stages, but leave that broadcast occurrence for the decomposition.
        const bool deferred_build = build && access.cast<const c::IdentityBroadcastMode>(build->mode());
        auto result = create_non_result_query_stages(deferred_build ? build->child() : child);
        if (deferred_build) result.new_plan = exchange_with_child(build, result.new_plan);
        children.push_back(result.new_plan);
        ready = ready && result.all_child_stages_materialized;
        stages.insert(stages.end(), result.new_stages.begin(), result.new_stages.end());
    }
    return {plan->with_new_children(std::move(children)), ready, std::move(stages)};
}
SparkPlan::Ptr AdaptiveSparkPlanExec::exchange_with_child(PlanningBorrow<const exchange::Exchange> plan, SparkPlan::Ptr child) const {
    return plan->with_new_children({child});
}
PlanningBorrow<const QueryStageExec> AdaptiveSparkPlanExec::new_query_stage(SparkPlan::Ptr plan) const {
    auto access = c::CurrentAccess::get();
    if (access.cast<const columnar::InMemoryTableScanLike>(plan)) {
        const auto optimized = optimize_query_stage(plan, false);
        if (!access.cast<const columnar::InMemoryTableScanLike>(optimized))
            throw std::logic_error("Custom AQE rules cannot transform table scan node to something else.");
        const auto stage = c::NodeFactory<TableCacheQueryStageExec>::make(access,
            stage_ids()->current_id(), optimized, table_cache_materialization_handler());
        stage_ids()->next_id();
        set_logical_link_for_new_query_stage(stage, plan);
        return stage;
    }
    auto exchange_plan = access.cast<const exchange::Exchange>(plan);
    if (!exchange_plan) throw std::logic_error("AQE newQueryStage requires Exchange or InMemoryTableScanLike");
    auto new_plan = prepared_shuffle_stage(plan);
    if (!new_plan) {
        auto optimized = exchange_with_child(exchange_plan,optimize_query_stage(exchange_plan->child(), false));
        new_plan = apply_post_stage_creation_rules(optimized, plan->supports_columnar());
        if (access.cast<const exchange::ShuffleExchangeLike>(exchange_plan) && defer_shuffle_stage(plan,new_plan)) return {};
    }
    PlanningBorrow<const QueryStageExec> stage;
    if (access.cast<const exchange::ShuffleExchangeLike>(exchange_plan)) {
        auto shuffle = access.cast<const exchange::ShuffleExchangeLike>(new_plan);
        if (!shuffle) throw std::logic_error("Custom columnar rules cannot transform shuffle node to something else.");
        auto binding = shuffle_stage_runtime(shuffle);
        stage = c::NodeFactory<ShuffleQueryStageExec>::make(access, stage_ids()->current_id(), new_plan,
            exchange_plan->canonicalized(), std::move(binding.runtime), binding.outcome, MaterializationPublication::Ptr{}, binding.read_source);
    } else {
        if (!access.cast<const exchange::BroadcastExchangeLike>(exchange_plan))
            throw std::logic_error("AQE Exchange is neither Shuffle nor Broadcast");
        auto broadcast = access.cast<const exchange::BroadcastExchangeLike>(new_plan);
        if (!broadcast) throw std::logic_error("Custom columnar rules cannot transform broadcast node to something else.");
        auto binding = broadcast_stage_runtime(broadcast);
        stage = c::NodeFactory<BroadcastQueryStageExec>::make(access, stage_ids()->current_id(), new_plan,
            exchange_plan->canonicalized(), std::move(binding.runtime), binding.outcome);
    }
    stage_ids()->next_id();
    set_logical_link_for_new_query_stage(stage, plan);
    return stage;
}
PlanningBorrow<const ResultQueryStageExec> AdaptiveSparkPlanExec::new_result_query_stage(
        ResultQueryStageExec::Handler handler, SparkPlan::Ptr plan) const {
    const auto optimized = apply_post_stage_creation_rules(optimize_query_stage(plan, true), supports_columnar());
    if (defer_result_stage(plan, optimized)) return {};
    auto access = c::CurrentAccess::get();
    auto stage = c::NodeFactory<ResultQueryStageExec>::make(access, stage_ids()->current_id(), optimized, handler);
    stage_ids()->next_id();
    set_logical_link_for_new_query_stage(stage, plan);
    return stage;
}
AdaptiveSparkPlanExec::ActionProgress AdaptiveSparkPlanExec::resume_prepared_result_stage(
        SparkPlan::Ptr prepared, SparkPlan::Ptr logical_source) const {
    if (!source_action_suspended() || !prepared || !logical_source ||
            c::CurrentAccess::get().cast<const ResultQueryStageExec>(executed_plan()))
        throw std::logic_error("native Result admission requires a suspended provisional source plan");
    action_turn_active_ = true;
    try {
        auto active = context()->session()->activate();
        auto access = c::CurrentAccess::get();
        std::optional<SparkPlan::AdaptiveLogicalLinkScope> links;
        if (auto logical=current_logical_plan()) links.emplace(logical, access.local(installed_replan_logical_));
        auto stage = c::NodeFactory<ResultQueryStageExec>::make(access,stage_ids()->current_id(),prepared,action_handler());
        stage_ids()->next_id();
        set_logical_link_for_new_query_stage(stage,logical_source);
        auto progress = continue_final_plan_update({stage,false,{stage}});
        action_turn_active_ = false;
        return progress;
    } catch (...) { release_action_state(); throw; }
}
AdaptiveSparkPlanExec::ActionProgress AdaptiveSparkPlanExec::resume_prepared_shuffle_stage() const {
    if (!source_action_suspended()) throw std::logic_error("Shuffle admission requires a suspended source action");
    action_turn_active_ = true;
    try {
        auto active = context()->session()->activate();
        auto progress = continue_final_plan_update(create_query_stages(action_handler(),executed_plan(),false));
        action_turn_active_ = false;
        return progress;
    } catch (...) { release_action_state(); throw; }
}
PlanningBorrow<const ExchangeQueryStageExec> AdaptiveSparkPlanExec::reuse_query_stage(
        PlanningBorrow<const ExchangeQueryStageExec> existing, PlanningBorrow<const exchange::Exchange> exchange_plan) const {
    auto stage = existing->new_reuse_instance(stage_ids()->current_id(), exchange_plan->output());
    stage_ids()->next_id();
    set_logical_link_for_new_query_stage(stage, exchange_plan);
    return stage;
}
void AdaptiveSparkPlanExec::set_logical_link_for_new_query_stage(PlanningBorrow<const QueryStageExec> stage, SparkPlan::Ptr plan) {
    auto link = plan->get_tag_value(TEMP_LOGICAL_PLAN_TAG);
    if (!link) if (const auto own = plan->logical_link()) link = own;
    if (!link) link = plan->collect_first<c::LogicalPlan::Ptr>([](const SparkPlan::Ptr &node) -> std::optional<c::LogicalPlan::Ptr> {
        if (auto temporary = node->get_tag_value(TEMP_LOGICAL_PLAN_TAG)) return temporary;
        if (auto ordinary = node->logical_link()) return ordinary;
        return {};
    });
    if (!link) throw std::logic_error("AQE query stage requires its original logical plan link");
    stage->set_logical_link(*link);
}
void AdaptiveSparkPlanExec::assert_stage_not_failed(PlanningBorrow<const QueryStageExec> stage) {
    if (stage->has_failed()) {
        auto access = c::CurrentAccess::get();
        c::PlanningFailure::rethrow(access, stage->error());
    }
}
void AdaptiveSparkPlanExec::initialize_replanning_state(SparkPlan::Ptr initial) const {
    auto logical = input_plan()->logical_link();
    if (!initial || !logical) throw std::logic_error("AQE initial input requires its actual logical link and prepared plan");
    auto access = c::CurrentAccess::get();
    auto queue = c::NodeFactory<StageMaterializationQueue>::make(access);
    fields_.get<4>() = access.member(initial);
    fields_.get<7>() = access.member(queue);
    fields_.get<5>() = access.member(logical);
    fields_.get<6>().clear();
}
void AdaptiveSparkPlanExec::record_created_stages(const CreateStageResult &result) const {
    if (!result.new_plan) throw std::logic_error("AQE stage creation produced no physical plan");
    auto access = c::CurrentAccess::get();
    auto stored_plan = access.member(result.new_plan);
    std::vector<cppgc::Member<const QueryStageExec>> stages;
    for (auto stage : result.new_stages) {
        if (!stage) throw std::invalid_argument("null created AQE stage");
        stages.push_back(access.member(stage));
    }
    stages.insert(stages.end(),fields_.get<6>().begin(),fields_.get<6>().end());
    fields_.get<4>() = stored_plan; fields_.get<6>() = std::move(stages);
}
AdaptiveSparkPlanExec::StageList AdaptiveSparkPlanExec::stages_to_replace() const {
    auto access = c::CurrentAccess::get(); StageList result;
    for (auto stage : fields_.get<6>()) result.push_back(access.local(stage));
    return result;
}
void AdaptiveSparkPlanExec::set_temp_tag_recursive(SparkPlan::Ptr plan, LogicalPtr logical) {
    plan->set_tag_value(TEMP_LOGICAL_PLAN_TAG,logical);
    for (auto child : plan->children()) set_temp_tag_recursive(child,logical);
}
void AdaptiveSparkPlanExec::clean_up_temp_tags(SparkPlan::Ptr plan) {
    plan->foreach([](const SparkPlan::Ptr &node) {
        if (node->get_tag_value(TEMP_LOGICAL_PLAN_TAG)) node->unset_tag_value(TEMP_LOGICAL_PLAN_TAG);
    });
}
AdaptiveSparkPlanExec::LogicalPtr AdaptiveSparkPlanExec::replace_with_query_stages_in_logical_plan(
        LogicalPtr plan, const StageList &stages) const {
    AdaptivePlanningTrace timing("replace_logical_stages");
    auto access = c::CurrentAccess::get();
    auto logical_plan = plan;
    const auto current = executed_plan();
    if (!logical_plan || !current) throw std::invalid_argument("AQE logical stage replacement requires current plans");
    for (auto stage : stages) {
        if (!stage) throw std::invalid_argument("null replacement AQE stage");
        if (!current->exists([&](const SparkPlan::Ptr &node) { return node == stage; })) continue;
        auto logical = stage->get_tag_value(TEMP_LOGICAL_PLAN_TAG);
        if (!logical) if (auto link = stage->logical_link()) logical = link;
        if (!logical) throw std::logic_error("AQE stage replacement requires actual logical node");
        // A native shared reader can have an ordinal Alias projection for
        // the other logical occurrence. That projection, not the cached
        // producer's logical link, defines the reused occurrence's output.
        std::optional<SparkPlan::Ptr> occurrence;
        if (auto shuffle = access.cast<const ShuffleQueryStageExec>(stage);
                shuffle && access.cast<const exchange::ReusedExchangeExec>(shuffle->plan())) {
            occurrence = current->collect_first<SparkPlan::Ptr>([&](const auto &node) -> std::optional<SparkPlan::Ptr> {
                auto project = access.cast<const ProjectExec>(node);
                if (!project || !project->logical_link()) return {};
                if (project->get_tag_value(reuse::ReuseExchangeAndSubquery::NATIVE_GROUPED_JOIN_OCCURRENCE).value_or(false)) {
                    // A shared Partial is only a state carrier. The occurrence
                    // represents its own logical aggregate through Final.
                    const auto final = access.cast<const aggregate::HashAggregateExec>(project->child());
                    if (!final || final->child() != stage) return {};
                } else if (project->child() != stage ||
                        !project->get_tag_value(reuse::ReuseExchangeAndSubquery::NATIVE_SHUFFLE_OCCURRENCE).value_or(false)) return {};
                const auto input = project->child()->output();
                const auto expressions = project->project_list();
                if (input.size() != expressions.size()) return {};
                for (size_t i = 0; i < input.size(); ++i) {
                    auto alias = access.cast<const c::Alias>(expressions[i]);
                    if (!alias || !alias->child()->fast_equals(*input[i])) return {};
                }
                return node;
            });
            if (occurrence) {
                // A discarded candidate may already have relinked the view
                // to a new LogicalQueryStage. Retry against the installed LP.
                logical = (*occurrence)->get_tag_value(TEMP_LOGICAL_PLAN_TAG).value_or((*occurrence)->logical_link());
            }
        }
        auto physical = occurrence ? occurrence : current->collect_first<SparkPlan::Ptr>([&](const SparkPlan::Ptr &node) -> std::optional<SparkPlan::Ptr> {
            if (node == stage) return node;
            if (auto tag = node->get_tag_value(TEMP_LOGICAL_PLAN_TAG); tag && *tag == *logical) return node;
            if (node->logical_link() == *logical) return node;
            return {};
        });
        if (!physical) throw std::logic_error("AQE stage replacement physical node not found");
        auto semantic_physical = *physical;
        const auto expected = (*logical)->output();
        const auto actual = semantic_physical->output();
        for (const auto &attribute : expected) if (!attribute)
            throw std::logic_error("AQE logical stage has a null output attribute");
        for (const auto &attribute : actual) if (!attribute)
            throw std::logic_error("AQE physical stage has a null output attribute");
        bool aligned = expected.size() == actual.size();
        if (aligned) for (size_t i = 0; i < expected.size(); ++i)
            aligned = aligned && expected[i]->fast_equals(*actual[i]);
        if (!aligned) {
            // Native preparation can append physical-only key slots before
            // an Exchange. LogicalQueryStage must expose real computation
            // with the original LP output, not relabel the wider Stage.
            ProjectExec::NamedList projects;
            for (const auto &attribute : expected) {
                const auto found = std::find_if(actual.begin(), actual.end(), [&](const auto &candidate) {
                    return candidate->expr_id() == attribute->expr_id();
                });
                if (found == actual.end() ||
                        !(*found)->data_type().EqualsIncludingCollation(attribute->data_type()) ||
                        !c::same_type_annotations((*found)->type_annotations(), attribute->type_annotations()) ||
                        ((*found)->nullable() && !attribute->nullable()))
                    throw std::logic_error("AQE physical stage cannot produce its original logical output identity/type");
                projects.push_back(attribute);
            }
            semantic_physical = c::NodeFactory<ProjectExec>::make(access, std::move(projects), semantic_physical);
            SparkPlan::AdaptiveLogicalLinkScope links(logical_plan);
            semantic_physical->set_logical_link(*logical);
        }
        if (occurrence) semantic_physical->set_tag_value(TEMP_LOGICAL_PLAN_TAG,*logical);
        else set_temp_tag_recursive(semantic_physical,*logical);
        auto replacement = c::NodeFactory<LogicalQueryStage>::make(access,*logical,semantic_physical);
        logical_plan = logical_plan->transform_down([&](const LogicalPtr &node) -> std::optional<LogicalPtr> {
            if (node == *logical) return replacement;
            return {};
        });
    }
    return logical_plan;
}
PlanningBorrow<const SparkPlanner> AdaptiveSparkPlanExec::replanning_planner() const { return context()->session()->planner(); }
std::optional<AdaptiveSparkPlanExec::ReoptimizedPlan> AdaptiveSparkPlanExec::re_optimize(LogicalPtr logical) const {
    auto active = context()->session()->activate_query();
    try {
        if (!logical) throw std::invalid_argument("AQE reOptimize requires a logical plan");
        auto optimized = [&] {
            AdaptivePlanningTrace timing("logical_optimization");
            logical->invalidate_stats_cache();
            auto optimizer = replanning_optimizer();
            if (!optimizer) throw std::logic_error("AQE reOptimize requires its actual optimizer");
            return optimizer->execute(logical);
        }();
        // Only this optimized graph's actual LogicalQueryStage nodes are
        // admitted to back-links during planner/preparation on this frame.
        SparkPlan::AdaptiveLogicalLinkScope links(optimized);
        auto physical = [&] {
            AdaptivePlanningTrace timing("physical_plan");
            auto planner = replanning_planner();
            if (!planner) throw std::logic_error("AQE reOptimize requires its actual planner");
            return QueryExecution::create_spark_plan(*planner,optimized);
        }();
        const auto conf = std::const_pointer_cast<sql::internal::SQLConf>(context()->session()->sql_conf());
        c::PlanChangeLogger<SparkPlan> logger(c::rule_executor_settings_from_sql_conf(conf).plan_change_log);
        const auto apply = [&](SparkPlan::Ptr current, const PhysicalRules &rules, const std::string &batch) {
            auto initial = current;
            for (auto rule : rules) {
                if (!rule) throw std::logic_error("null AQE physical rule");
                AdaptivePlanningTrace timing("physical_rule", AdaptivePlanningTrace::enabled() ? rule->rule_name().c_str() : nullptr);
                auto next = rule->apply(current);
                if (!next) throw std::logic_error("AQE physical rule returned no plan");
                logger.log_rule(rule->rule_name(),current,next); current = next;
            }
            logger.log_batch(batch,initial,current); return current;
        };
        {
            AdaptivePlanningTrace timing("physical_preparation");
            physical = apply(physical,query_post_planner_strategy_rules(),"AQE Query Post Planner Strategy Rules");
            physical = prepare_native_expression_keys(physical);
            auto rules = preprocessing_rules(); auto preparations = query_stage_preparation_rules();
            rules.insert(rules.end(),preparations.begin(),preparations.end());
            physical = prepare_native_shuffle_join_keys(apply(physical,rules,"AQE Replanning"));
        }
        auto access = c::CurrentAccess::get();
        // Replanning can reconstruct separate Partial state identities even
        // when the initial native plan shared a grouped join. Rebind above
        // Final before admission. Never rewrite an already lowered graph.
        if (!initial_input_is_lowered() && conf->exchange_reuse_enabled()) {
            const auto native = context()->session()->native_batch_preparation_options();
            if (native && native->exchange_reuse) {
                AdaptivePlanningTrace timing("reuse_join_subplans");
                auto rule = c::NodeFactory<reuse::ReuseExchangeAndSubquery>::make(access, true, false, true);
                const auto shared = rule->reuse_native_join_subplans(physical, true);
                if (shared != physical && exchange::ValidateRequirements::validate(*shared)) physical = shared;
            }
        }
        if (auto broadcast = access.cast<const exchange::BroadcastExchangeLike>(input_plan()); broadcast &&
                !access.cast<const exchange::BroadcastExchangeLike>(physical))
            physical = broadcast->with_new_children({physical});
        {
            AdaptivePlanningTrace timing("validate_candidate");
            validate_reoptimized_plan(physical);
        }
        return ReoptimizedPlan{physical,optimized};
    } catch (const InvalidAQEPlanException &error) {
        log_replanning_rejection(error.what(),error.plan()); return {};
    }
}
bool AdaptiveSparkPlanExec::replan_and_adopt() const {
    auto access = c::CurrentAccess::get();
    auto active = context()->session()->activate_query();
    auto old_physical = executed_plan(); auto old_logical = current_logical_plan();
    if (!old_physical || !old_logical) throw std::logic_error("AQE replanning state not initialized");
    if (access.cast<const ResultQueryStageExec>(old_physical)) return false;
    auto logical = replace_with_query_stages_in_logical_plan(old_logical,stages_to_replace());
    auto candidate = re_optimize(logical);
    if (!candidate) return false;
    AdaptivePlanningTrace timing("compare_and_adopt");
    auto evaluator = replanning_cost_evaluator();
    if (!evaluator) throw std::logic_error("AQE replanning cost evaluator unavailable");
    auto original_cost = evaluator->evaluate_cost(old_physical);
    auto new_cost = evaluator->evaluate_cost(candidate->physical);
    if (!original_cost || !new_cost) throw std::logic_error("AQE cost evaluator returned no cost");
    const auto comparison = new_cost->compare(original_cost);
    if (comparison < 0 || (new_cost->equals(original_cost) && !old_physical->fast_equals(*candidate->physical))) {
        auto stored_physical = access.member(candidate->physical);
        auto stored_logical = access.member(candidate->logical);
        if (defer_reoptimized_plan(candidate->physical)) {
            if (pending_reoptimized_plan()) throw std::logic_error("AQE replan already awaits native installation");
            pending_replan_.get<0>() = stored_physical; pending_replan_.get<1>() = stored_logical;
            return false;
        }
        clean_up_temp_tags(candidate->physical);
        fields_.get<4>() = stored_physical; fields_.get<5>() = stored_logical; fields_.get<6>().clear();
        return true;
    }
    return false;
}
AdaptiveSparkPlanExec::ActionProgress AdaptiveSparkPlanExec::resume_reoptimized_plan(bool installed) const {
    if (!source_action_suspended() || !pending_reoptimized_plan())
        throw std::logic_error("AQE replan receipt requires its suspended source action");
    action_turn_active_ = true;
    try {
        auto active = context()->session()->activate_query();
        auto candidate = pending_reoptimized_plan();
        if (installed) {
            clean_up_temp_tags(candidate);
            fields_.get<4>() = pending_replan_.get<0>(); fields_.get<5>() = pending_replan_.get<1>();
            installed_replan_logical_ = pending_replan_.get<1>();
            // Cost-selected LPs already incorporated those source Stages.
            // Cache-only PP changes keep the LP and its pending replacements.
            if (!pending_reuse_preserves_stages_) fields_.get<6>().clear();
        }
        discard_reoptimized_plan();
        auto result = continue_final_plan_update(create_query_stages(action_handler(),executed_plan(),false));
        action_turn_active_ = false;
        return result;
    } catch (...) { release_action_state(); throw; }
}
std::vector<StageMaterializationSubmission::Ptr> AdaptiveSparkPlanExec::materialize_new_stages(
        const CreateStageResult &result) const {
    AdaptivePlanningTrace timing("submit_stages");
    auto access=c::CurrentAccess::get();
    if (!fields_.get<7>() || !current_logical_plan()) throw std::logic_error("AQE event action not initialized");
    auto active=context()->session()->activate_query();
    record_created_stages(result);
    auto stages=result.new_stages;
    std::stable_partition(stages.begin(),stages.end(),[&](const auto &stage) {
        return bool(access.cast<const BroadcastQueryStageExec>(stage));
    });
    std::vector<StageMaterializationSubmission::Ptr> submissions;
    for (auto stage : stages) {
        try {
            auto future=stage->materialize();
            if (!future.valid()) throw std::logic_error("AQE materialize returned no actual future");
            auto submission=c::NodeFactory<StageMaterializationSubmission>::make(access,
                StageMaterializationSubmission::Source{stage,future.outcome()},access.local(fields_.get<7>()),context());
            // A cache hit already has a settled future and has no Job to
            // register. Publish through the same action queue as a cold fill.
            if (access.cast<const TableCacheQueryStageExec>(stage) && future.outcome()->ready()) {
                try {
                    submission->deliver_ready();
                } catch (...) {
                    // Once queued, a cleanup exception cannot change the
                    // settled outcome into a submission failure.
                    if (!submission->delivered()) throw;
                }
            } else {
                on_stage_submitted(submission);
            }
            submissions.push_back(submission);
        } catch (const std::bad_alloc &) { throw; }
        catch (const lemo::Cancelled &) {
            // Generic planning capture deliberately propagates cancellation.
            // The source eager-failure path must still publish and cancel
            // previously submitted stages before rethrowing this exact error.
            auto error = std::current_exception();
            auto witness = c::PlanningNativeErrorWitness::certify<lemo::Cancelled>(error);
            auto failure = c::PlanningFailure::capture_native(access, error, witness);
            stage->publish_error(failure);
            clean_up_and_throw_exception({failure}, stage->id());
        }
        catch (...) {
            auto failure=c::PlanningFailure::capture_current(access);
            stage->publish_error(failure);
            clean_up_and_throw_exception({failure},stage->id());
        }
    }
    return submissions;
}
std::optional<AdaptiveSparkPlanExec::CreateStageResult> AdaptiveSparkPlanExec::process_materialization_events(
        ResultQueryStageExec::Handler handler) const {
    auto access=c::CurrentAccess::get();
    if (!fields_.get<7>()) throw std::logic_error("AQE event action not initialized");
    auto events=access.local(fields_.get<7>())->drain();
    if (events.empty()) return {};
    auto active=context()->session()->activate_query();
    std::vector<c::PlanningFailure::Ptr> errors;
    bool current_event = false;
    for (auto event : events) {
        auto stage=event->stage();
        if (std::any_of(retired_shuffle_outcomes_.begin(), retired_shuffle_outcomes_.end(), [&](const auto &outcome) {
                return access.local(outcome) == stage->outcome();
            })) continue;
        current_event = true;
        if (auto error=event->failure()) {
            stage->publish_error(error);
            errors.push_back(error);
        } else if (const auto broadcast=access.cast<const BroadcastQueryStageExec>(stage)) {
            BroadcastQueryStageCompletion::success(*broadcast,event->result());
        } else {
            stage->publish_result(event->result());
        }
    }
    if (!current_event) return {};
    if (!errors.empty()) clean_up_and_throw_exception(errors,{});
    if (!pending_reoptimized_plan() && !access.cast<const ResultQueryStageExec>(executed_plan())) (void)replan_and_adopt();
    if (pending_reoptimized_plan()) return {};
    return create_query_stages(handler,executed_plan(),false);
}
void AdaptiveSparkPlanExec::retire_shuffle_stages(
        const std::vector<PlanningBorrow<const ShuffleQueryStageExec>> &stages) const {
    if (stages.empty()) return;
    if (action_turn_active_ || !fields_.get<7>())
        throw std::logic_error("native Shuffle recovery requires a suspended source action");
    auto access = c::CurrentAccess::get();
    // An in-flight Result handler may already consume this graph. Its native
    // runtime must recover reads; a planning callback cannot resubmit it.
    if (access.cast<const ResultQueryStageExec>(executed_plan()))
        throw UnsupportedQueryExecutionPath("native source Shuffle recovery after Result submission");
    auto retired = retired_shuffle_outcomes_;
    for (auto stage : stages) {
        if (!stage || !stage->outcome() || !stage->outcome()->ready())
            throw std::invalid_argument("native Shuffle recovery requires settled invalidated source stages");
        const auto outcome = access.member(stage->outcome());
        if (std::find(retired.begin(), retired.end(), outcome) == retired.end()) retired.push_back(outcome);
    }
    const auto matches = [&](PlanningBorrow<const QueryStageExec> stage) {
        return std::any_of(retired.begin(), retired.end(), [&](const auto &outcome) { return access.local(outcome) == stage->outcome(); });
    };
    executed_plan()->foreach([&](const SparkPlan::Ptr &node) {
        auto read = access.cast<const AQEShuffleReadExec>(node);
        auto stage = read ? access.cast<const QueryStageExec>(read->child()) : PlanningBorrow<const QueryStageExec>{};
        if (stage && matches(stage) && !can_restore_admitted_read(read))
            throw UnsupportedQueryExecutionPath("native source recovery requires rebuilding AQE partition-spec reads");
    });
    auto restored_reuses = restored_reuse_plans_;
    // QueryStage is a leaf. Do not invalidate a healthy downstream output
    // merely because its historical plan mentions an old upstream Stage.
    const std::function<SparkPlan::Ptr(SparkPlan::Ptr)> restore = [&](SparkPlan::Ptr node) -> SparkPlan::Ptr {
        if (auto read = access.cast<const AQEShuffleReadExec>(node)) {
            auto source = access.cast<const QueryStageExec>(read->child());
            if (source && matches(source) && can_restore_admitted_read(read)) return restore(read->child());
        }
        auto stage = access.cast<const ShuffleQueryStageExec>(node);
        if (stage && matches(stage)) {
            if (auto reused = access.cast<const exchange::ReusedExchangeExec>(stage->plan())) {
                // The link belongs to the reused Stage occurrence, not its
                // inner Exchange leaf. Restore a fresh wrapper with that link
                // before the old outcome is evicted.
                auto restored_reuse = c::NodeFactory<exchange::ReusedExchangeExec>::make(
                    access, reused->output(), reused->child());
                const auto link = stage->logical_link();
                if (!link) throw std::logic_error("native reused Shuffle recovery lost its original logical link");
                restored_reuse->set_logical_link(link);
                restored_reuses.push_back(access.member(restored_reuse));
                return restored_reuse;
            }
            node = stage->plan();
        }
        SparkPlan::Children children;
        for (auto child : node->children()) children.push_back(restore(child));
        // Preserve the same source child-replacement semantics while allowing
        // native lineage to record the exact reconstructed Exchange object.
        if (auto exchange = access.cast<const exchange::Exchange>(node))
            return exchange_with_child(exchange,children.at(0));
        return node->with_new_children(std::move(children));
    };
    const auto restored = restore(executed_plan());
    auto logical = input_plan()->logical_link();
    if (!logical) throw std::logic_error("native Shuffle recovery lost its original logical link");
    auto replacements = fields_.get<6>();
    replacements.erase(std::remove_if(replacements.begin(), replacements.end(), [&](const auto &stage) {
        return matches(access.local(stage));
    }), replacements.end());
    restored->foreach([&](const SparkPlan::Ptr &node) {
        auto stage = access.cast<const QueryStageExec>(node);
        if (stage && !matches(stage)) {
            const auto stored = access.member(stage);
            if (std::find(replacements.begin(), replacements.end(), stored) == replacements.end()) replacements.push_back(stored);
        }
    });
    // Rebuild logical links from the original logical input. LogicalQueryStage
    // nodes from an earlier replan must not retain revoked runtime statistics.
    for (auto outcome : retired) context()->evict_stage(access.local(outcome));
    fields_.get<4>() = access.member(restored);
    fields_.get<5>() = access.member(logical);
    fields_.get<6>() = std::move(replacements);
    retired_shuffle_outcomes_ = std::move(retired);
    restored_reuse_plans_ = std::move(restored_reuses);
    is_final_plan_ = false;
}
void AdaptiveSparkPlanExec::retire_result_read_outcomes(
        const std::vector<PlanningBorrow<const ShuffleQueryStageExec>> &stages) const {
    auto access = c::CurrentAccess::get();
    if (!source_action_suspended() || !access.cast<const ResultQueryStageExec>(executed_plan()))
        throw std::logic_error("native Result read recovery requires its suspended Result action");
    auto retired = retired_shuffle_outcomes_;
    for (auto stage : stages) {
        if (!stage || !stage->outcome() || !stage->outcome()->ready())
            throw std::invalid_argument("native Result read invalidation requires settled source stages");
        const auto outcome = access.member(stage->outcome());
        if (std::find(retired.begin(),retired.end(),outcome) == retired.end()) retired.push_back(outcome);
    }
    for (auto outcome : retired) context()->evict_stage(access.local(outcome));
    retired_shuffle_outcomes_ = std::move(retired);
    // Keep the exact Result Stage, handler/Future, queue and current graph.
    // Late Shuffle events cannot publish; native recovery owns all new work.
}
bool AdaptiveSparkPlanExec::shuffle_stage_retired(PlanningBorrow<const ShuffleQueryStageExec> stage) const {
    auto access = c::CurrentAccess::get();
    return stage && std::any_of(retired_shuffle_outcomes_.begin(), retired_shuffle_outcomes_.end(), [&](const auto &outcome) {
        return access.local(outcome) == stage->outcome();
    });
}
AdaptiveSparkPlanExec::ActionProgress AdaptiveSparkPlanExec::resume_after_shuffle_invalidation() const {
    if (!action_active_ || action_turn_active_)
        throw std::logic_error("native Shuffle recovery requires an active suspended source action");
    action_turn_active_ = true;
    try {
        auto active = context()->session()->activate_query();
        auto progress = continue_final_plan_update(create_query_stages(action_handler(), executed_plan(), false));
        action_turn_active_ = false;
        return progress;
    } catch (...) { release_action_state(); throw; }
}
[[noreturn]] void AdaptiveSparkPlanExec::clean_up_and_throw_exception(
        const std::vector<c::PlanningFailure::Ptr> &errors,std::optional<int32_t> early) const {
    if (errors.empty()) throw std::invalid_argument("AQE cleanup requires actual stage failures");
    executed_plan()->foreach([&](const SparkPlan::Ptr &node) {
        if (auto stage=c::CurrentAccess::get().cast<const ExchangeQueryStageExec>(node);stage &&
                (!early || stage->id()!=*early)) {
            try { stage->cancel("The corresponding SQL query has failed."); }
            catch (const std::bad_alloc &) { throw; }
            catch (const std::exception &error) { log_stage_cancellation_error(stage,error); }
        }
    });
    if (errors.size()==1) {
        auto access=c::CurrentAccess::get();c::PlanningFailure::rethrow(access,errors[0]);
    }
    throw StageMaterializationException(errors);
}
bool AdaptiveSparkPlanExec::same_parameters(const SparkPlan &other) const {
    const auto &adaptive = static_cast<const AdaptiveSparkPlanExec &>(other);
    return input_plan()->fast_equals(*adaptive.input_plan());
}
} // namespace lemo::execution::adaptive
