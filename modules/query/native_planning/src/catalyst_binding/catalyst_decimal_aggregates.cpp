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
#include "lemo/native_planning/catalyst_decimal_aggregates.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_optimizer_primitives.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include <duckdb/common/types/decimal.hpp>
namespace lemo {
namespace c = catalyst;
c::DecimalAggregateKind NativeDecimalAggregateBackend::qualify(const c::AggregateExpression &expression, bool window) const {
    if (window || expression.mode() != c::AggregateMode::Complete || expression.is_distinct())
        return c::DecimalAggregateKind::None;
    if (expression.filter()) {
        const auto predicate = *expression.filter();
        if (!predicate->resolved() || predicate->data_type().HasAlias() ||
            !predicate->data_type().EqualsIncludingCollation(duckdb::LogicalType::BOOLEAN))
            return c::DecimalAggregateKind::None;
    }
    // DecimalAggregates preserves the exact predicate and result identity.
    // DuckDB continues to own FILTER evaluation and aggregate input selection.
    return native_decimal_sum_qualified(connection(), *expression.aggregate_function()) ?
        c::DecimalAggregateKind::Sum : c::DecimalAggregateKind::None;
}
c::PlanningBorrow<const c::UnscaledValue> NativeDecimalAggregateBackend::bind_unscaled(
        const c::PlanningBorrow<const c::UnscaledValue> &expression) const {
    return bind_native_unscaled_value(connection(), expression);
}
c::PlanningBorrow<const c::AggregateFunction> NativeDecimalAggregateBackend::bind_aggregate(c::DecimalAggregateKind kind,
        c::Expression::Ptr input, const c::AggregateFunction &original) const {
    if (kind != c::DecimalAggregateKind::Sum) throw c::UnsupportedOptimizerPath("native Decimal backend only qualifies ordinary Sum");
    const auto unscaled = c::CurrentAccess::get().cast<const c::UnscaledValue>(input);
    return bind_native_unscaled_decimal_sum(connection(), unscaled, original);
}
c::PlanningBorrow<const c::MakeDecimal> NativeDecimalAggregateBackend::bind_decimal(
        const c::PlanningBorrow<const c::MakeDecimal> &expression) const {
    if (!expression || expression->precision() != duckdb::Decimal::MAX_WIDTH_DECIMAL || expression->null_on_overflow())
        throw std::invalid_argument("native decimal Sum requires checked Decimal(38) finalization");
    return bind_native_make_decimal(connection(), expression);
}
c::PlanningBorrow<const c::Divide> NativeDecimalAggregateBackend::bind_divide(
        const c::PlanningBorrow<const c::Divide> &expression) const {
    auto access = c::CurrentAccess::get();
    return access.cast<const c::Divide>(bind_native_binary_arithmetic(connection(), expression));
}
c::PlanningBorrow<const c::Cast> NativeDecimalAggregateBackend::bind_cast(
        const c::PlanningBorrow<const c::Cast> &expression) const {
    return CatalystExpressionCompiler(connection(), c::AttributeSeq({})).bind_cast(expression);
}
} // namespace lemo
