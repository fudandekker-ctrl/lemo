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
#include "cspark/catalyst/analysis/integral_division_type_coercion.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
namespace cspark::catalyst {
Expression::Ptr IntegralDivisionTypeCoercion::apply(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null IntegralDivisionTypeCoercion expression");
    const auto *division = dynamic_cast<const IntegralDivide *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (!division) return expression;
    const auto convert = [&](const Expression::Ptr &child) -> Expression::Ptr {
        const auto type = child->data_type();
        if (type == duckdb::LogicalType::TINYINT || type == duckdb::LogicalType::SMALLINT || type == duckdb::LogicalType::INTEGER)
            return cast(child, duckdb::LogicalType::BIGINT);
        return child;
    };
    // Source evaluates left preparation before right preparation.
    auto left = convert(division->left());
    auto right = convert(division->right());
    return expression->with_new_children({std::move(left), std::move(right)});
}
Expression::Rule IntegralDivision::transform() const {
    return [helper = helper()](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (!expression->children_resolved()) return {};
        auto result = helper->apply(expression);
        return result == expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
} // namespace cspark::catalyst
