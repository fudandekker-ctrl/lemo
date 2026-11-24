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
#include "cspark/catalyst/optimizer/eliminate_aggregate_filter.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"

namespace cspark::catalyst {
LogicalPlan::Ptr EliminateAggregateFilter::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("EliminateAggregateFilter: null plan");
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::AGGREGATE_EXPRESSION) &&
            bits.contains_pattern(TreePattern::TRUE_OR_FALSE_LITERAL);
    }, rule_id(), [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        const auto *aggregate = dynamic_cast<const AggregateExpression *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!aggregate || !aggregate->filter()) return {};
        const auto *literal = dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = (*aggregate->filter()); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!literal || literal->data_type() != duckdb::LogicalType::BOOLEAN || literal->value().IsNull()) return {};
        const auto &function = aggregate->aggregate_function();
        if (literal->value().GetValue<bool>())
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<AggregateExpression>::make(access, function, aggregate->mode(),
                aggregate->is_distinct(), std::nullopt, aggregate->result_id()); }();
        if (!function->resolved())
            throw UnsupportedOptimizerPath("EliminateAggregateFilter: unresolved aggregate");
        // Approved native qualification: DuckDB can project arguments before
        // applying the aggregate FILTER. Discarding them must not hide errors
        // or change observable nondeterministic evaluation.
        if (!function->deterministic() ||
            std::any_of(function->children().begin(), function->children().end(), [](const Expression::Ptr &argument) {
                return !argument->deterministic() || argument->throwable();
            }))
            throw UnsupportedOptimizerPath("EliminateAggregateFilter: unqualified argument evaluation");
        if (!evaluate_empty_value())
            throw UnsupportedOptimizerPath("EliminateAggregateFilter: native empty aggregate evaluator unavailable");
        // Native init/finalize errors escape. default_result() is deliberately
        // not used: its absence does not establish an empty-input NULL result.
        auto value = evaluate_empty_value()(*function);
        if (!value.type().EqualsIncludingCollation(function->data_type()) ||
            (!function->nullable() && value.IsNull()))
            throw UnsupportedOptimizerPath("EliminateAggregateFilter: invalid native empty aggregate result");
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, std::move(value), function->type_annotations()); }();
    });
}
} // namespace cspark::catalyst
