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

#include "lemo/execution/adaptive/reuse_adaptive_subquery.hpp"
#include "lemo/execution/reused_subquery_exec.hpp"
#include "lemo/execution/subquery.hpp"
namespace lemo::execution::adaptive {
namespace c = catalyst;
SparkPlan::Ptr ReuseAdaptiveSubquery::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("adaptive subquery reuse requires a plan");
    if (!conf()->subquery_reuse_enabled()) return plan;
    auto access = c::CurrentAccess::get();
    auto context = access.local(fields_.get<0>());
    return plan->transform_all_expressions_with_pruning([](const c::TreePatternBits &bits) {
        return bits.contains_pattern(c::TreePattern::PLAN_EXPRESSION);
    }, c::unknown_rule_id, [&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
        auto sub = access.cast<const ExecSubqueryExpression>(expression);
        if (!sub) return {};
        auto original = sub->plan();
        auto representative = context->cache_subquery(original->canonicalized(), original);
        if (representative != original)
            return sub->with_new_plan(c::NodeFactory<ReusedSubqueryExec>::make(access, representative));
        return sub;
    });
}
} // namespace lemo::execution::adaptive
