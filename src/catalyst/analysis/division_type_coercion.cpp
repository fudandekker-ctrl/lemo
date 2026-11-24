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
#include "cspark/catalyst/analysis/division_type_coercion.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
namespace cspark::catalyst {
Expression::Ptr DivisionTypeCoercion::apply(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null DivisionTypeCoercion expression");
    const auto *division = dynamic_cast<const Divide *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (!division) return expression;
    const auto type = division->data_type();
    if (type == duckdb::LogicalType::DOUBLE) return expression;
    if (type.id() == duckdb::LogicalTypeId::DECIMAL) return expression;
    const auto numeric_or_null = [](const Expression::Ptr &child) {
        const auto type = child->data_type();
        return type.IsNumeric() || type == duckdb::LogicalType::SQLNULL;
    };
    if (!numeric_or_null(division->left()) || !numeric_or_null(division->right())) return expression;
    // Alias/annotations need independent native cast qualification. They must
    // not be mistaken for the exact source primitive numeric domain.
    for (const auto &child : division->children())
        if (child->data_type().HasAlias() || child->type_annotations())
            throw UnsupportedAnalysisPath("DivisionTypeCoercion native aliased/annotated numeric domain is not qualified");
    auto left = cast(division->left(), duckdb::LogicalType::DOUBLE);
    auto right = cast(division->right(), duckdb::LogicalType::DOUBLE);
    return expression->with_new_children({std::move(left), std::move(right)});
}
Expression::Rule Division::transform() const {
    return [helper = helper()](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (!expression->children_resolved()) return {};
        auto result = helper->apply(expression);
        return result == expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
} // namespace cspark::catalyst
