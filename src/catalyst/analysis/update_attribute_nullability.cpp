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
#include "cspark/catalyst/analysis/update_attribute_nullability.hpp"
#include <unordered_map>
namespace cspark::catalyst {
LogicalPlan::Ptr UpdateAttributeNullability::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null UpdateAttributeNullability plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &) { return true; },
        rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
            if (!node->resolved() || CurrentAccess::get().cast<const LeafNode>(node)) return node;
            if (!node->children_resolved()) return {};
            std::unordered_map<ExprId, bool, ExprIdHash> nullabilities;
            for (const auto &child : node->children()) {
                for (const auto &attribute : child->output()) {
                    const auto found = nullabilities.emplace(attribute->expr_id(), false).first;
                    found->second = found->second || attribute->nullable();
                }
            }
            return node->transform_expressions([&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
                const auto attribute = CurrentAccess::get().cast<const Attribute>(expression);
                if (!attribute) return {};
                const auto found = nullabilities.find(attribute->expr_id());
                if (found == nullabilities.end()) return {};
                return attribute->with_nullability(found->second);
            });
        });
}
} // namespace cspark::catalyst
