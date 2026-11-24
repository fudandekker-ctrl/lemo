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
#include "cspark/catalyst/analysis/eliminate_lazy_expression.hpp"
#include "cspark/catalyst/analysis/lazy_expression.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr EliminateLazyExpression::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null EliminateLazyExpression plan");
    return plan->resolve_expressions_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::LAZY_EXPRESSION);
    }, unknown_rule_id, [](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (const auto *lazy = dynamic_cast<const LazyExpression *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return lazy->child();
        return {};
    });
}
} // namespace cspark::catalyst
