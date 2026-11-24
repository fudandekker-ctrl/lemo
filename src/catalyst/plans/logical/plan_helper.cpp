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
#include "cspark/catalyst/plans/logical/plan_helper.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/udtf.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
namespace cspark::catalyst {
Expression::Children PlanHelper::special_expressions_in_unsupported_operator(const LogicalPlan &plan) {
    std::optional<bool> lateral_only;
    const auto only_in_lateral = [&] {
        if (!lateral_only) {
            const auto *join = dynamic_cast<const LateralJoin *>(&plan);
            bool allowed = join != nullptr;
            if (join) {
                if (join->condition() && AggregateExpression::contains_aggregate(**join->condition())) allowed = false;
                if (allowed) for (const auto &e : join->right()->join_cond())
                    if (AggregateExpression::contains_aggregate(*e)) { allowed = false; break; }
            }
            lateral_only = allowed;
        }
        return *lateral_only;
    };
    Expression::Children invalid;
    for (const auto &root : plan.expressions()) root->foreach([&](const Expression::Ptr &e) {
        if (CurrentAccess::get().cast<const WindowExpression>(e)) {
            if (!dynamic_cast<const Window *>(&plan)) invalid.push_back(e);
        } else if (CurrentAccess::get().cast<const AggregateExpression>(e)) {
            if (!dynamic_cast<const Aggregate *>(&plan) && !dynamic_cast<const Window *>(&plan) &&
                !dynamic_cast<const CollectMetrics *>(&plan) && !only_in_lateral()) invalid.push_back(e);
        } else if (CurrentAccess::get().cast<const Generator>(e)) {
            if (!dynamic_cast<const Generate *>(&plan) && !dynamic_cast<const BaseEvalUDTF *>(&plan)) invalid.push_back(e);
        }
    });
    return invalid;
}
} // namespace cspark::catalyst
