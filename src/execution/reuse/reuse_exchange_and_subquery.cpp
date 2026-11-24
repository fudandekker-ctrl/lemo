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
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/execution/reuse/reuse_exchange_and_subquery.hpp"
#include "cspark/execution/exchange/exchange.hpp"
#include "cspark/execution/reused_subquery_exec.hpp"
#include "cspark/execution/subquery.hpp"
#include <unordered_map>
namespace cspark::execution::reuse {
namespace c = catalyst;
namespace {
struct PlanHash {
    size_t operator()(const SparkPlan::Ptr &plan) const { return plan->hash_code(); }
};
struct PlanEqual {
    bool operator()(const SparkPlan::Ptr &left, const SparkPlan::Ptr &right) const {
        return left->fast_equals(*right);
    }
};
}
SparkPlan::Ptr ReuseExchangeAndSubquery::apply(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    if (!plan) throw std::invalid_argument("null reuse preparation input");
    if (!exchange_reuse_enabled() && !subquery_reuse_enabled()) return plan;
    std::unordered_map<Ptr, PlanningBorrow<const exchange::Exchange>, PlanHash, PlanEqual> exchanges;
    std::unordered_map<Ptr, PlanningBorrow<const BaseSubqueryExec>, PlanHash, PlanEqual> subqueries;
    const auto has_plan_expression = [](const c::TreePatternBits &bits) {
        return bits.contains_pattern(c::TreePattern::PLAN_EXPRESSION);
    };
    const auto reuse = [&](const auto &self, const Ptr &current) -> Ptr {
        return current->transform_up_with_pruning([](const c::TreePatternBits &bits) {
            return bits.contains_pattern(c::TreePattern::EXCHANGE) ||
                bits.contains_pattern(c::TreePattern::PLAN_EXPRESSION);
        }, c::unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
            if (exchange_reuse_enabled()) {
                if (auto exchange_plan = c::CurrentAccess::get().cast<const exchange::Exchange>(node)) {
                    auto cached = exchanges.emplace(exchange_plan->canonicalized(), exchange_plan).first->second;
                    if (cached.get() != exchange_plan.get())
                        return c::NodeFactory<exchange::ReusedExchangeExec>::make(access, exchange_plan->output(), std::move(cached));
                    return cached;
                }
            }
            return node->transform_expressions_up_with_pruning(has_plan_expression, c::unknown_rule_id,
                [&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
                    auto sub = c::CurrentAccess::get().cast<const ExecSubqueryExpression>(expression);
                    if (!sub) return {};
                    auto subquery = c::CurrentAccess::get().cast<const BaseSubqueryExec>(self(self, sub->plan()));
                    if (!subquery) throw std::logic_error("subquery reuse lost BaseSubqueryExec type");
                    if (subquery_reuse_enabled()) {
                        auto cached = subqueries.emplace(subquery->canonicalized(), subquery).first->second;
                        if (cached.get() != subquery.get()) subquery = c::NodeFactory<ReusedSubqueryExec>::make(access, std::move(cached));
                        else subquery = std::move(cached);
                    }
                    return sub->with_new_plan(std::move(subquery));
                });
        });
    };
    return reuse(reuse, plan);
}
} // namespace cspark::execution::reuse
