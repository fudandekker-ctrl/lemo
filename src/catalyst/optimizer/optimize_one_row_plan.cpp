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
#include "cspark/catalyst/optimizer/optimize_one_row_plan.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/sql/internal/sql_conf_module.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr OptimizeOneRowPlan::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null OptimizeOneRowPlan plan");
    const bool enable_for_streaming = conf()->get_conf(
        *sql::internal::SQLConfModule::get().streaming_optimize_one_row_plan_enabled);
    const auto at_most_one = [](std::optional<int64_t> bound) { return bound && *bound <= 1; };
    const auto eligible = [enable_for_streaming](const Ptr &child) {
        return enable_for_streaming || !child->is_streaming();
    };
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_any_pattern({TreePattern::SORT, TreePattern::AGGREGATE});
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto sort = CurrentAccess::get().cast<const Sort>(node)) {
            if (at_most_one(sort->child()->max_rows()) && eligible(sort->child())) return sort->child();
            if (!sort->global() && at_most_one(sort->child()->max_rows_per_partition()) && eligible(sort->child()))
                return sort->child();
        }
        if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(node)) {
            const auto &child = aggregate->child();
            if (aggregate->group_only() && at_most_one(child->max_rows()) && eligible(child))
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, aggregate->aggregate_expressions(), child); }();
            if (at_most_one(child->max_rows()) && eligible(child)) {
                return aggregate->transform_expressions([](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
                    const auto call = CurrentAccess::get().cast<const AggregateExpression>(expression);
                    if (!call || !call->is_distinct()) return {};
                    return [&] { auto access = CurrentAccess::get(); return NodeFactory<AggregateExpression>::make(access, call->aggregate_function(), call->mode(),
                        false, call->filter(), call->result_id()); }();
                });
            }
        }
        return {};
    });
}
} // namespace cspark::catalyst
