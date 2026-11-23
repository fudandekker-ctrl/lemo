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
#include "cspark/catalyst/optimizer/null_down_propagation.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
namespace cspark::catalyst {
namespace {
bool supported_null_intolerant(const Expression::Ptr &expression) {
    if (!expression->null_intolerant() || expression->children().empty()) return false;
    if (dynamic_cast<const Not *>(expression.get())) return true;
    const bool ordering = dynamic_cast<const GreaterThan *>(expression.get()) ||
        dynamic_cast<const GreaterThanOrEqual *>(expression.get()) ||
        dynamic_cast<const LessThan *>(expression.get()) ||
        dynamic_cast<const LessThanOrEqual *>(expression.get());
    // Splitting binary evaluation can skip a later child; native errors must survive.
    const auto *comparison = dynamic_cast<const BinaryComparison *>(expression.get());
    return ordering && expression->deterministic() && !expression->throwable() &&
        comparison->native_binding()->non_null_inputs_produce_non_null;
}
}
LogicalPlan::Ptr NullDownPropagation::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null NullDownPropagation plan");
    const auto has_null_check = [](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::NULL_CHECK); };
    return plan->transform_with_pruning(has_null_check, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        return node->transform_expressions_down_with_pruning(has_null_check, rule_id(), [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const bool is_null = dynamic_cast<const IsNull *>(expression.get()) != nullptr;
            if (!is_null && !dynamic_cast<const IsNotNull *>(expression.get())) return {};
            const auto &input = expression->children()[0];
            if (!supported_null_intolerant(input)) return {};
            Expression::Ptr result;
            for (const auto &child : input->children()) {
                Expression::Ptr check = is_null ? Expression::Ptr(std::make_shared<IsNull>(child)) : Expression::Ptr(std::make_shared<IsNotNull>(child));
                if (!result) result = std::move(check);
                else if (is_null) result = std::make_shared<Or>(result, check);
                else result = std::make_shared<And>(result, check);
            }
            return result;
        });
    });
}
} // namespace cspark::catalyst
