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
#include "cspark/catalyst/optimizer/remove_redundant_sorts.hpp"

namespace cspark::catalyst {
LogicalPlan::Ptr RemoveRedundantSorts::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null RemoveRedundantSorts plan");
    return recursive_remove_sort(plan, false);
}
LogicalPlan::Ptr RemoveRedundantSorts::recursive_remove_sort(const Ptr &plan, bool optimize_global_sort) const {
    if (!plan->tree_pattern_bits().contains_pattern(TreePattern::SORT)) return plan;
    if (const auto sort = CurrentAccess::get().cast<const Sort>(plan)) {
        if (!sort->global()) {
            if (SortOrder::ordering_satisfies(sort->child()->output_ordering(), sort->order()))
                return recursive_remove_sort(sort->child(), false);
            return sort->with_new_children({recursive_remove_sort(sort->child(), true)});
        }
        const auto child = recursive_remove_sort(sort->child(), false);
        if (optimize_global_sort) {
            // Keep the original range distribution and the query snapshot, but
            // no fixed count/advisory size: source leaves coalescing to AQE.
            return CurrentOrigin::with_origin(sort->origin(), [&]() -> Ptr {
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<RepartitionByExpression>::make(access,
                    [&] { const auto values = sort->order(); return LogicalPlan::Expressions(values.begin(), values.end()); }(), child,
                    std::nullopt, std::nullopt, options_value()); }();
            });
        }
        return sort->with_new_children({child});
    }
    // Unlike EliminateSorts, this flag never crosses an ordinary plan node.
    return plan->map_children([&](const auto &child) { return recursive_remove_sort(child, false); });
}
} // namespace cspark::catalyst
