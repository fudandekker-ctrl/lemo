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
#include "cspark/catalyst/analysis/eliminate_unions.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr EliminateUnions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null EliminateUnions plan");
    return plan->resolve_operators_down_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::UNION);
    }, rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
        if (const auto *un = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) if (un->children().size() == 1) return un->children().front();
        return {};
    });
}
} // namespace cspark::catalyst
