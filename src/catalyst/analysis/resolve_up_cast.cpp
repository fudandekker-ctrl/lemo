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
#include "cspark/catalyst/analysis/resolve_up_cast.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr ResolveUpCast::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveUpCast plan");
    const auto has_upcast = [](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::UP_CAST); };
    return plan->resolve_operators_up_with_pruning(has_upcast, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        if (!node->children_resolved() || node->resolved()) return {};
        return node->transform_expressions_with_pruning(has_upcast, rule_id(), [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto upcast = CurrentAccess::get().cast<const UpCast>(expression);
            if (!upcast) return {};
            if (!upcast->child()->resolved()) return upcast;
            return resolution()->resolve(upcast);
        });
    });
}
} // namespace cspark::catalyst
