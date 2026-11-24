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
#include "cspark/catalyst/optimizer/replace_expressions.hpp"
#include "cspark/catalyst/expressions/runtime_replaceable.hpp"
namespace cspark::catalyst {
Expression::Ptr ReplaceExpressions::replace(const Expression::Ptr &expression) {
    if (const auto runtime = CurrentAccess::get().cast<const RuntimeReplaceable>(expression)) return replace(runtime->replacement());
    return expression->map_children(replace);
}
LogicalPlan::Ptr ReplaceExpressions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ReplaceExpressions plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::RUNTIME_REPLACEABLE);
    }, unknown_rule_id, [](const Ptr &p) -> std::optional<Ptr> { return p->map_expressions(replace); });
}
} // namespace cspark::catalyst
