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
#include "lemo/catalyst/optimizer/decimal_aggregates.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <cmath>
namespace lemo::catalyst {
Expression::Ptr DecimalAggregates::rewrite(const Expression::Ptr &expression) const {
    auto access = CurrentAccess::get();
    const auto window = access.cast<const WindowExpression>(expression);
    const auto aggregate = access.cast<const AggregateExpression>(window ? window->window_function() : expression);
    if (!aggregate || !aggregate->resolved()) return expression;
    const auto function = aggregate->aggregate_function();
    if (function->children().size() != 1) return expression;
    const auto input = function->children()[0];
    const auto type = input->data_type();
    if (type.HasAlias() || type.id() != duckdb::LogicalTypeId::DECIMAL) return expression;
    const auto precision = duckdb::DecimalType::GetWidth(type), scale = duckdb::DecimalType::GetScale(type);
    const auto kind = backend()->qualify(*aggregate, bool(window));
    if ((kind != DecimalAggregateKind::Sum || precision + 10 > 18) &&
        (kind != DecimalAggregateKind::Average || precision + 4 > 15)) return expression;
    // Native output types remain authoritative. A native DOUBLE average must
    // not be changed into Spark's DECIMAL result by a relational optimization.
    const auto output = expression->data_type();
    if (output.HasAlias() || output.id() != duckdb::LogicalTypeId::DECIMAL ||
        (kind == DecimalAggregateKind::Sum && duckdb::DecimalType::GetScale(output) != scale) ||
        (kind == DecimalAggregateKind::Average && (duckdb::DecimalType::GetWidth(output) != precision + 4 ||
            duckdb::DecimalType::GetScale(output) != scale + 4))) return expression;
    const auto unscaled_request = NodeFactory<UnscaledValue>::make(access, input);
    const auto unscaled = backend()->bind_unscaled(unscaled_request);
    if (!unscaled || unscaled->child() != input || !unscaled->binding_matches_input())
        throw std::logic_error("invalid native UnscaledValue binding");
    const auto reduced = backend()->bind_aggregate(kind, unscaled, *function);
    if (!reduced || !reduced->resolved() || reduced->children().size() != 1 || reduced->children()[0] != unscaled)
        throw std::logic_error("invalid native decimal aggregate binding");
    Expression::Ptr result = NodeFactory<AggregateExpression>::make(access, reduced, aggregate->mode(),
        aggregate->is_distinct(), aggregate->filter(), aggregate->result_id());
    if (window) result = NodeFactory<WindowExpression>::make(access, result, window->window_spec());
    if (kind == DecimalAggregateKind::Sum) {
        const auto request = NodeFactory<MakeDecimal>::make(access, result, duckdb::DecimalType::GetWidth(output), scale, false);
        // DuckDB Decimal SUM raises on final overflow independently of the
        // frontend ANSI setting. Its replacement must keep that behavior.
        const auto decimal = backend()->bind_decimal(request);
        if (!decimal || decimal->child() != result || decimal->precision() != request->precision() ||
            decimal->scale() != request->scale() || decimal->null_on_overflow() != request->null_on_overflow() || !decimal->binding_matches_input())
            throw std::logic_error("invalid native MakeDecimal binding");
        result = decimal;
    } else {
        const auto divisor = NodeFactory<Literal>::make(access, duckdb::Value::DOUBLE(std::pow(10.0, scale)));
        const auto request = NodeFactory<Divide>::make(access, result, divisor, EvalMode::Ansi);
        const auto divide = backend()->bind_divide(request);
        if (!divide || divide->left() != result || divide->right() != divisor || !divide->binding_matches_input())
            throw std::logic_error("invalid native decimal average division binding");
        const auto cast_request = NodeFactory<Cast>::make(access, divide, output);
        const auto conversion = backend()->bind_cast(cast_request);
        if (!conversion || conversion->child() != divide || !conversion->data_type().EqualsIncludingCollation(output) || !conversion->binding_matches_input())
            throw std::logic_error("invalid native decimal average cast binding");
        result = conversion;
    }
    if (!result->data_type().EqualsIncludingCollation(output) || result->nullable() != expression->nullable() ||
        !same_type_annotations(result->type_annotations(), expression->type_annotations())) return expression;
    return result;
}
LogicalPlan::Ptr DecimalAggregates::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null DecimalAggregates plan");
    // An unconfigured invocation cannot decide whether a configured rule
    // can rewrite this node, so do not cache an ineffective result.
    if (!backend()) return plan;
    const auto relevant = [](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::SUM) || bits.contains_pattern(TreePattern::AVERAGE);
    };
    return plan->transform_with_pruning(relevant, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        // Preserve top-down rewriting, but keep a declined Window atomic.
        // Descending into its AggregateExpression would bypass qualify(window)
        // and could install MakeDecimal as an invalid window-function child.
        const auto transform = [&](const auto &self, const Expression::Ptr &expression) -> Expression::Ptr {
            if (!relevant(expression->tree_pattern_bits())) return expression;
            auto result = CurrentOrigin::with_origin(expression->origin(), [&] { return rewrite(expression); });
            if (result != expression) result->copy_tags_from(*expression);
            if (CurrentAccess::get().cast<const WindowExpression>(expression)) return result;
            return result->map_children([&](const Expression::Ptr &child) { return self(self, child); });
        };
        return node->map_expressions([&](const Expression::Ptr &expression) { return transform(transform, expression); });
    });
}
} // namespace lemo::catalyst
