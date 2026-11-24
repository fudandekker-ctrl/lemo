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
#include "cspark/catalyst/analysis/resolve_binary_arithmetic.hpp"
#include "cspark/catalyst/analysis/binary_arithmetic_with_datetime_resolver.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr ResolveBinaryArithmetic::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveBinaryArithmetic plan");
    return plan->resolve_expressions_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::BINARY_ARITHMETIC);
    }, rule_id(), [](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if ((dynamic_cast<const Add *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const Subtract *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
             dynamic_cast<const Multiply *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const Divide *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) && expression->children_resolved())
            return BinaryArithmeticWithDatetimeResolver::resolve(expression);
        return {};
    });
}
} // namespace cspark::catalyst
