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
#include "cspark/catalyst/analysis/string_literal_type_coercion.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/datetime_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
namespace cspark::catalyst {
Expression::Ptr StringLiteralTypeCoercion::apply(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null StringLiteralTypeCoercion expression");
    const bool add = dynamic_cast<const DateAdd *>(expression.get());
    if (!add && !dynamic_cast<const DateSub *>(expression.get())) return expression;
    const auto &days = expression->children()[1];
    if (days->data_type().id() != duckdb::LogicalTypeId::VARCHAR || !days->foldable()) return expression;
    if (!evaluate_) throw UnsupportedAnalysisPath("StringLiteralCoercion native eager evaluator unavailable");
    auto converted = cast(days, duckdb::LogicalType::INTEGER);
    auto value = evaluate_(converted, add ? "date_add" : "date_sub");
    if (value.type() != duckdb::LogicalType::INTEGER || value.type().HasAlias())
        throw std::logic_error("StringLiteralCoercion native evaluator returned a non-INTEGER value");
    if (value.IsNull()) throw UnsupportedAnalysisPath("StringLiteralCoercion NULL unboxing/native semantics require qualification");
    auto result = CurrentOrigin::with_origin(expression->origin(), [&]() -> Expression::Ptr {
        auto literal = std::make_shared<Literal>(std::move(value));
        if (add) return std::make_shared<DateAdd>(expression->children()[0], std::move(literal));
        return std::make_shared<DateSub>(expression->children()[0], std::move(literal));
    });
    result->copy_tags_from(*expression);
    return result;
}
Expression::Rule StringLiteralCoercion::transform() const {
    return [helper = helper_](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (!expression->children_resolved()) return {};
        auto result = helper->apply(expression);
        return result == expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
} // namespace cspark::catalyst
