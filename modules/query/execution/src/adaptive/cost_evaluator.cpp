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
#include "lemo/execution/adaptive/cost_evaluator.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/joins/shuffled_join.hpp"
#include "lemo/execution/adaptive/shuffle_partitions_util.hpp"
namespace lemo::execution::adaptive {
CostEvaluator::Ptr CostEvaluator::instantiate(const std::string &name, PlanningBorrow<const QueryExecutionSession> session) {
    if (!session) throw std::invalid_argument("configured cost evaluator requires its actual Session");
    auto evaluator = session->adaptive_cost_evaluator(name);
    if (!evaluator) throw std::invalid_argument("A valid AQE cost evaluator must be specified by config spark.sql.adaptive.customCostEvaluatorClass, but " + name + " resulted in zero valid evaluator.");
    return evaluator;
}
Cost::Ptr SimpleCostEvaluator::evaluate_cost(SparkPlan::Ptr plan) const {
    if (!plan) throw std::invalid_argument("cost evaluation requires a physical plan");
    auto access = catalyst::CurrentAccess::get();
    uint32_t shuffles = 0, skew = 0;
    plan->foreach([&](const SparkPlan::Ptr &node) {
        if (access.cast<const exchange::ShuffleExchangeLike>(node)) ++shuffles;
    });
    if (force_) plan->foreach([&](const SparkPlan::Ptr &node) {
        auto join = access.cast<const joins::ShuffledJoin>(node);
        if (join && join->is_skew_join()) ++skew;
    });
    // Source Int counts and JVM Long bit packing; no signed C++ shifts.
    const int64_t signed_shuffles = shuffles <= uint32_t(INT32_MAX) ? int64_t(shuffles) : int64_t(shuffles) - (int64_t(1) << 32);
    const auto value = force_ ? spark_long((uint64_t(uint32_t(0)-skew) << 32) | uint64_t(signed_shuffles)) : signed_shuffles;
    return catalyst::NodeFactory<SimpleCost>::make(access,value);
}
} // namespace lemo::execution::adaptive
