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

#include "lemo/execution/dynamicpruning/plan_dynamic_pruning_filters.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/joins/hashed_relation_broadcast_mode.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/execution/in_subquery_exec.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/adaptive/adaptive_spark_plan_exec.hpp"
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/list_query.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
namespace lemo::execution::dynamicpruning {
namespace c = catalyst;
sql::internal::SQLConf::Ptr PlanDynamicPruningFilters::conf() const {
    return std::const_pointer_cast<sql::internal::SQLConf>(session()->sql_conf());
}
PlanDynamicPruningFilters::Ptr PlanDynamicPruningFilters::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("DPP requires a physical plan");
    if (!conf()->dynamic_partition_pruning_enabled()) return plan;
    auto access = c::CurrentAccess::get();
    return plan->transform_all_expressions_with_pruning([](const c::TreePatternBits &bits) {
        return bits.contains_pattern(c::TreePattern::DYNAMIC_PRUNING_SUBQUERY);
    }, c::unknown_rule_id, [&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
        auto pruning = access.cast<const c::DynamicPruningSubquery>(expression);
        if (!pruning) return {};
        auto active = session()->activate_query();
        if (!active) throw UnsupportedQueryExecutionPath("DPP Session activation unavailable");
        auto planner = session()->planner();
        if (!planner) throw UnsupportedQueryExecutionPath("DPP planner unavailable");
        const auto keys = pruning->build_keys();
        const auto physical = conf()->exchange_reuse_enabled() && !keys.empty() ?
            QueryExecution::create_spark_plan(*planner, pruning->build_plan()) : SparkPlan::Ptr{};
        const bool reuse = physical && plan->exists([&](const Ptr &node) {
            auto join = access.cast<const joins::BroadcastHashJoinExec>(node);
            if (!join) return false;
            const auto build = join->build_side() == c::BuildLeft ? join->left() : join->right();
            return build->same_result(*physical);
        });
        if (reuse) {
            const auto executed = QueryExecution::prepare_executed_plan(session(), physical);
            // DuckDB uses typed key slots, unlike Spark's JVM Long packing.
            // Match the existing native BroadcastHashJoin/DPP adapter exactly.
            const auto bound = c::BindReferences::bind_references(keys, c::AttributeSeq(executed->output()));
            const auto mode = c::NodeFactory<joins::HashedRelationBroadcastMode>::make(access, bound);
            const auto exchange = c::NodeFactory<exchange::BroadcastExchangeExec>::make(access, mode, executed);
            const auto values = c::NodeFactory<SubqueryBroadcastExec>::make(access,
                "dynamicpruning#" + std::to_string(pruning->expr_id().id), pruning->broadcast_key_indices(), keys, exchange);
            const auto in = c::NodeFactory<InSubqueryExec>::make(access, pruning->child(), values, pruning->expr_id(),
                session()->in_subquery_runtime());
            return c::NodeFactory<c::DynamicPruningExpression>::make(access, in);
        }
        if (pruning->only_in_broadcast()) {
            if (context_) return c::Literal::true_literal();
            return c::NodeFactory<c::DynamicPruningExpression>::make(access,
                c::NodeFactory<c::Literal>::make(access, duckdb::Value::BOOLEAN(true)));
        }
        c::Expression::Children groups;
        c::Aggregate::AggregateList outputs;
        for (auto index : pruning->broadcast_key_indices()) {
            if (index < 0 || size_t(index) >= keys.size()) throw std::invalid_argument("DPP build key index out of range");
            const auto alias = c::NodeFactory<c::Alias>::make(access, keys[size_t(index)], keys[size_t(index)]->simple_string(25));
            groups.push_back(alias); outputs.push_back(alias);
        }
        const auto aggregate = c::NodeFactory<c::Aggregate>::make(access, groups, outputs, pruning->build_plan());
        if (const auto context = access.local(context_); context &&
                pruning->pruning_key()->data_type() == duckdb::LogicalType::BIGINT) {
            SparkPlan::Ptr prepared;
            try {
                prepared = QueryExecution::prepare_executed_plan(session(), aggregate, context);
            } catch (const UnsupportedQueryExecutionPath &) {
                return c::Literal::true_literal();
            } catch (const UnsupportedNativePreparation &) {
                return c::Literal::true_literal();
            }
            const auto adaptive = access.cast<const adaptive::AdaptiveSparkPlanExec>(prepared);
            if (!adaptive || adaptive->context() != context)
                throw std::logic_error("independent DPP changed its adaptive Context");
            const auto values = c::NodeFactory<SubqueryExec>::make(access,
                "dynamicpruning#" + std::to_string(pruning->expr_id().id), adaptive);
            if (const auto backend = session()->native_rdd_backend()) values->bind_rdd_backend(backend);
            const auto in = c::NodeFactory<InSubqueryExec>::make(access, pruning->child(), values,
                pruning->expr_id(), session()->in_subquery_runtime());
            return c::NodeFactory<c::DynamicPruningExpression>::make(access, in);
        }
        if (prepare_native_independent_) {
            const auto executed = QueryExecution::prepare_executed_plan(session(), aggregate);
            const auto values = c::NodeFactory<SubqueryExec>::make(access,
                "dynamicpruning#" + std::to_string(pruning->expr_id().id), executed);
            if (const auto backend = session()->native_rdd_backend()) values->bind_rdd_backend(backend);
            const auto in = c::NodeFactory<InSubqueryExec>::make(access, pruning->child(), values, pruning->expr_id(),
                session()->in_subquery_runtime(), true);
            return c::NodeFactory<c::DynamicPruningExpression>::make(access, in);
        }
        const auto list = c::NodeFactory<c::ListQuery>::make(access, aggregate, c::Expression::Children{}, c::ExprId::new_expr_id(),
            int32_t(aggregate->output().size()));
        const auto in = c::NodeFactory<c::InSubquery>::make(access, c::Expression::Children{pruning->child()}, list);
        return c::NodeFactory<c::DynamicPruningExpression>::make(access, in);
    });
}
} // namespace lemo::execution::dynamicpruning
