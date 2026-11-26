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
// C++ adaptation of Spark 4.0.1 ValidateSparkPlan.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/adaptive/validate_spark_plan.hpp"
#include "lemo/execution/adaptive/broadcast_query_stage_exec.hpp"
#include "lemo/execution/adaptive/invalid_aqe_plan_exception.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
namespace lemo::execution::adaptive {
namespace c = catalyst;
void ValidateSparkPlan::validate(Ptr plan) {
    auto access = c::CurrentAccess::get();
    const auto validate_join = [&](auto join) {
        auto build = join->build_side() == c::BuildLeft ? join->left() : join->right();
        auto probe = join->build_side() == c::BuildLeft ? join->right() : join->left();
        if (!access.cast<const BroadcastQueryStageExec>(build)) validate(build);
        validate(probe);
    };
    if (auto join = access.cast<const joins::BroadcastHashJoinExec>(plan)) validate_join(join);
    else if (auto join = access.cast<const joins::BroadcastNestedLoopJoinExec>(plan)) validate_join(join);
    else if (access.cast<const BroadcastQueryStageExec>(plan))
        throw InvalidAQEPlanException("Invalid broadcast query stage", plan);
    else for (auto child : plan->children()) validate(child);
}
ValidateSparkPlan::Ptr ValidateSparkPlan::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("ValidateSparkPlan requires a physical plan");
    validate(plan);
    return plan;
}
} // namespace lemo::execution::adaptive
