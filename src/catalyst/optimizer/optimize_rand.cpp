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
#include "lemo/catalyst/optimizer/optimize_rand.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
namespace lemo::catalyst {
namespace {
bool double_literal(const Expression::Ptr &expression) {
    const auto literal = CurrentAccess::get().cast<const Literal>(expression);
    return literal && !literal->value().IsNull() && !literal->data_type().HasAlias() &&
        literal->data_type() == duckdb::LogicalType::DOUBLE;
}
}
PlanningBorrow<const BinaryComparison> OptimizeRand::swap_comparison(const PlanningBorrow<const BinaryComparison> &comparison) {
    auto access = CurrentAccess::get();
    // NativeComparisonBinding stores shared type-only facts for the four
    // ordering operators. Swapping same-typed operands retains those facts.
    const auto binding = comparison->native_binding();
    if (access.cast<const LessThan>(comparison)) return NodeFactory<GreaterThan>::make(access, comparison->right(), comparison->left(), binding);
    if (access.cast<const LessThanOrEqual>(comparison)) return NodeFactory<GreaterThanOrEqual>::make(access, comparison->right(), comparison->left(), binding);
    if (access.cast<const GreaterThan>(comparison)) return NodeFactory<LessThan>::make(access, comparison->right(), comparison->left(), binding);
    if (access.cast<const GreaterThanOrEqual>(comparison)) return NodeFactory<LessThanOrEqual>::make(access, comparison->right(), comparison->left(), binding);
    return comparison;
}
Expression::Ptr OptimizeRand::eliminate_rand(const PlanningBorrow<const BinaryComparison> &comparison) {
    auto access = CurrentAccess::get();
    if (!access.cast<const Rand>(comparison->left()) || !double_literal(comparison->right())) return comparison;
    // Only literal metadata is inspected here. Rand/seed evaluation stays in
    // the native execution prerequisite; no local random generator is added.
    const double value = access.cast<const Literal>(comparison->right())->value().GetValue<double>();
    if (access.cast<const GreaterThan>(comparison)) {
        if (value < 0.0) return Literal::true_literal();
        if (value >= 1.0) return Literal::false_literal();
    } else if (access.cast<const GreaterThanOrEqual>(comparison)) {
        if (value <= 0.0) return Literal::true_literal();
        if (value >= 1.0) return Literal::false_literal();
    } else if (access.cast<const LessThan>(comparison)) {
        if (value >= 1.0) return Literal::true_literal();
        if (value <= 0.0) return Literal::false_literal();
    } else if (access.cast<const LessThanOrEqual>(comparison)) {
        if (value >= 1.0) return Literal::true_literal();
        if (value < 0.0) return Literal::false_literal();
    }
    return comparison;
}
LogicalPlan::Ptr OptimizeRand::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null OptimizeRand plan");
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::EXPRESSION_WITH_RANDOM_SEED) &&
            bits.contains_pattern(TreePattern::LITERAL) && bits.contains_pattern(TreePattern::BINARY_COMPARISON);
    }, rule_id(), [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        auto access = CurrentAccess::get();
        const auto comparison = access.cast<const BinaryComparison>(expression);
        if (!comparison) return {};
        const auto left_random = access.cast<const Rand>(comparison->left());
        const auto right_random = access.cast<const Rand>(comparison->right());
        const auto native = qualification();
        const auto random = left_random ? left_random : right_random;
        if (!random || !native || !native(*random)) return {};
        if (double_literal(comparison->left()) && access.cast<const Rand>(comparison->right()))
            return eliminate_rand(swap_comparison(comparison));
        if (access.cast<const Rand>(comparison->left()) && double_literal(comparison->right()))
            return eliminate_rand(comparison);
        return {};
    });
}
} // namespace lemo::catalyst
