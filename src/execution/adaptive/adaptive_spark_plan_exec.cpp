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

#include "lemo/execution/adaptive/adaptive_spark_plan_exec.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_rule.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
namespace lemo::execution::adaptive {
namespace c = catalyst;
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
        const auto applied = rule->apply(optimized);
        if (!applied) throw std::logic_error("AQE query stage rule returned no physical plan");
        auto result = applied;
        if (c::CurrentAccess::get().cast<const AQEShuffleReadRule>(rule) && !applied->fast_equals(*optimized)) {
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
        SparkPlan::Ptr input, AdaptiveExecutionContext::Ptr context, QueryStageIdGenerator::Ptr ids, bool columnar) {
    if (!input || !context || !ids) throw std::invalid_argument("AdaptiveSparkPlan requires input, query context and controller Stage IDs");
    return {LeafExecNode::prepare_base(access), {access.member(input), access.member(context), access.member(ids), columnar}};
}
AdaptiveSparkPlanExec::CreateStageResult AdaptiveSparkPlanExec::create_query_stages(
        ResultQueryStageExec::Handler handler, SparkPlan::Ptr plan, bool first_run) const {
    auto access = c::CurrentAccess::get();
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
        result.new_plan = stage;
        result.all_child_stages_materialized = false;
        result.new_stages.push_back(stage);
    }
    return result;
}
AdaptiveSparkPlanExec::CreateStageResult AdaptiveSparkPlanExec::create_non_result_query_stages(SparkPlan::Ptr plan) const {
    if (!plan) throw std::invalid_argument("AQE stage creation requires a physical plan");
    auto access = c::CurrentAccess::get();
    if (auto exchange_plan = access.cast<const exchange::Exchange>(plan)) {
        // The quick cache lookup deliberately precedes child traversal.
        const auto existing = context()->find_stage(exchange_plan->canonicalized());
        if (existing && context()->session()->sql_conf()->exchange_reuse_enabled()) {
            auto stage = reuse_query_stage(existing, exchange_plan);
            const bool ready = stage->is_materialized();
            return {stage, ready, ready ? std::vector<PlanningBorrow<const QueryStageExec>>{} :
                std::vector<PlanningBorrow<const QueryStageExec>>{stage}};
        }
        auto result = create_non_result_query_stages(exchange_plan->child());
        const auto new_plan = exchange_plan->with_new_children({result.new_plan});
        if (result.all_child_stages_materialized) {
            auto stage = access.cast<const ExchangeQueryStageExec>(new_query_stage(new_plan));
            if (context()->session()->sql_conf()->exchange_reuse_enabled()) {
                const auto cached = context()->cache_stage(stage->plan()->canonicalized(), stage);
                if (cached != stage) stage = reuse_query_stage(cached, exchange_plan);
            }
            const bool ready = stage->is_materialized();
            return {stage, ready, ready ? std::vector<PlanningBorrow<const QueryStageExec>>{} :
                std::vector<PlanningBorrow<const QueryStageExec>>{stage}};
        }
        return {new_plan, false, std::move(result.new_stages)};
    }
    // InMemoryTableScanLike/TableCacheQueryStageExec do not exist in the native
    // node domain yet. Their separate source branch is not translated here.
    if (auto stage = access.cast<const QueryStageExec>(plan)) {
        assert_stage_not_failed(stage);
        return {stage, stage->is_materialized(), {}};
    }
    if (plan->children().empty()) return {plan, true, {}};
    SparkPlan::Children children;
    std::vector<PlanningBorrow<const QueryStageExec>> stages;
    bool ready = true;
    for (const auto &child : plan->children()) {
        auto result = create_non_result_query_stages(child);
        children.push_back(result.new_plan);
        ready = ready && result.all_child_stages_materialized;
        stages.insert(stages.end(), result.new_stages.begin(), result.new_stages.end());
    }
    return {plan->with_new_children(std::move(children)), ready, std::move(stages)};
}
PlanningBorrow<const QueryStageExec> AdaptiveSparkPlanExec::new_query_stage(SparkPlan::Ptr plan) const {
    auto access = c::CurrentAccess::get();
    auto exchange_plan = access.cast<const exchange::Exchange>(plan);
    if (!exchange_plan) throw std::logic_error("AQE newQueryStage requires Exchange; table-cache stages are not translated");
    auto optimized = exchange_plan->with_new_children({optimize_query_stage(exchange_plan->child(), false)});
    auto new_plan = apply_post_stage_creation_rules(optimized, plan->supports_columnar());
    PlanningBorrow<const QueryStageExec> stage;
    if (access.cast<const exchange::ShuffleExchangeLike>(exchange_plan)) {
        auto shuffle = access.cast<const exchange::ShuffleExchangeLike>(new_plan);
        if (!shuffle) throw std::logic_error("Custom columnar rules cannot transform shuffle node to something else.");
        auto binding = shuffle_stage_runtime(shuffle);
        stage = c::NodeFactory<ShuffleQueryStageExec>::make(access, stage_ids()->current_id(), new_plan,
            exchange_plan->canonicalized(), std::move(binding.runtime), binding.outcome);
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
    auto access = c::CurrentAccess::get();
    auto stage = c::NodeFactory<ResultQueryStageExec>::make(access, stage_ids()->current_id(), optimized, handler);
    stage_ids()->next_id();
    set_logical_link_for_new_query_stage(stage, plan);
    return stage;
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
bool AdaptiveSparkPlanExec::same_parameters(const SparkPlan &other) const {
    return input_plan()->fast_equals(*static_cast<const AdaptiveSparkPlanExec &>(other).input_plan());
}
} // namespace lemo::execution::adaptive
