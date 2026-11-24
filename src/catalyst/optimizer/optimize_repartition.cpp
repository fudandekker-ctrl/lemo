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
#include "cspark/catalyst/optimizer/optimize_repartition.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"

namespace cspark::catalyst {
LogicalPlan::Ptr OptimizeRepartition::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null OptimizeRepartition plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::REPARTITION_OPERATION);
    }, rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
        const auto *repartition = dynamic_cast<const RepartitionByExpression *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!repartition || repartition->partition_expressions().empty() ||
            ![&] { const auto planning_range_0 = repartition->partition_expressions(); return std::all_of(planning_range_0.begin(), planning_range_0.end(),
                [](const auto &expression) { return expression->foldable(); }); }() || repartition->opt_num_partitions()) return {};
        // Optimizer.scala1346-1354 changes only optNumPartitions. Keep query
        // options and the source constructor's advisory/count invariant.
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<RepartitionByExpression>::make(access, repartition->partition_expressions(), repartition->child(),
            1, repartition->opt_advisory_partition_size(), repartition->partition_expression_options()); }();
    });
}
} // namespace cspark::catalyst
