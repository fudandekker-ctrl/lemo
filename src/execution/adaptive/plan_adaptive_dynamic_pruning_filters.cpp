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
#include "lemo/execution/adaptive/plan_adaptive_dynamic_pruning_filters.hpp"
#include "lemo/execution/in_subquery_exec.hpp"
#include "lemo/execution/subquery_adaptive_broadcast_exec.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/joins/hashed_relation_broadcast_mode.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
namespace lemo::execution::adaptive {
namespace c = catalyst;
sql::internal::SQLConf::Ptr PlanAdaptiveDynamicPruningFilters::conf() const {
    return std::const_pointer_cast<sql::internal::SQLConf>(root()->context()->session()->sql_conf());
}
bool PlanAdaptiveDynamicPruningFilters::can_reuse(SparkPlan::Ptr plan, SparkPlan::Ptr exchange) {
    auto access = c::CurrentAccess::get();
    if (auto join = access.cast<const joins::BroadcastHashJoinExec>(plan)) {
        auto build = join->build_side() == c::BuildLeft ? join->left() : join->right();
        if (build->same_result(*exchange)) return true;
    }
    // Source AdaptiveSparkPlanHelper.allChildren, deliberately not subqueries.
    if (auto adaptive = access.cast<const AdaptiveSparkPlanExec>(plan)) return can_reuse(adaptive->executed_plan(), exchange);
    if (auto stage = access.cast<const QueryStageExec>(plan)) return can_reuse(stage->plan(), exchange);
    for (auto child : plan->children()) if (can_reuse(child, exchange)) return true;
    return false;
}
PlanAdaptiveDynamicPruningFilters::Ptr PlanAdaptiveDynamicPruningFilters::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("adaptive DPP requires a physical plan");
    if (!conf()->dynamic_partition_pruning_enabled()) return plan;
    auto access = c::CurrentAccess::get();
    return plan->transform_all_expressions_with_pruning([](const c::TreePatternBits &bits) {
        return bits.contains_pattern(c::TreePattern::DYNAMIC_PRUNING_EXPRESSION) && bits.contains_pattern(c::TreePattern::IN_SUBQUERY_EXEC);
    }, c::unknown_rule_id, [&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
        auto dynamic = access.cast<const c::DynamicPruningExpression>(expression); if (!dynamic) return {};
        auto in = access.cast<const InSubqueryExec>(dynamic->child()); if (!in) return {};
        auto subquery = access.cast<const SubqueryAdaptiveBroadcastExec>(in->plan()); if (!subquery) return {};
        auto adaptive = access.cast<const AdaptiveSparkPlanExec>(subquery->child()); if (!adaptive) return {};
        const auto keys = subquery->build_keys();
        // Same native typed-slot mode used by BroadcastHashJoinExec. Spark's
        // JVM Long packing/extraction is not this backend's hash representation.
        const auto bound = c::BindReferences::bind_references(keys, c::AttributeSeq(adaptive->executed_plan()->output()));
        auto mode = c::NodeFactory<joins::HashedRelationBroadcastMode>::make(access, bound);
        auto broadcast = c::NodeFactory<exchange::BroadcastExchangeExec>::make(access, mode, adaptive->executed_plan());
        PlanningBorrow<const BaseSubqueryExec> values;
        if (conf()->exchange_reuse_enabled() && !keys.empty() && can_reuse(root(), broadcast)) {
            auto logical = adaptive->executed_plan()->logical_link();
            if (!logical) throw std::logic_error("DPP reusable Exchange requires actual logical link");
            broadcast->set_logical_link(logical);
            auto copied = adaptive->with_input_plan(broadcast);
            values = c::NodeFactory<SubqueryBroadcastExec>::make(access, subquery->name(), subquery->indices(), keys, copied);
        } else if (subquery->only_in_broadcast()) {
            return c::NodeFactory<c::DynamicPruningExpression>::make(access, c::Literal::true_literal());
        } else {
            c::LogicalPlan::Expressions groups; c::Aggregate::AggregateList aliases;
            for (auto index : subquery->indices()) {
                if (index < 0 || size_t(index) >= keys.size()) throw std::invalid_argument("DPP key index out of range");
                auto alias = c::NodeFactory<c::Alias>::make(access, keys[index], keys[index]->simple_string(25));
                groups.push_back(alias); aliases.push_back(alias);
            }
            auto aggregate = c::NodeFactory<c::Aggregate>::make(access, groups, aliases, subquery->build_plan());
            auto prepared = QueryExecution::prepare_executed_plan(adaptive->context()->session(), aggregate, adaptive->context());
            auto next = access.cast<const AdaptiveSparkPlanExec>(prepared);
            if (!next || !next->is_subquery() || next->context() != adaptive->context()) throw std::logic_error("DPP fallback must retain the shared adaptive context");
            values = c::NodeFactory<SubqueryExec>::make(access, subquery->name(), next);
        }
        return c::NodeFactory<c::DynamicPruningExpression>::make(access, in->with_new_pruning_plan(values));
    });
}
} // namespace lemo::execution::adaptive
