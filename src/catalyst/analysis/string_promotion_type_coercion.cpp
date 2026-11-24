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
#include "cspark/catalyst/analysis/string_promotion_type_coercion.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
namespace cspark::catalyst {
namespace {
bool string(const Expression::Ptr &e) { return e->data_type().id() == duckdb::LogicalTypeId::VARCHAR; }
bool interval(const Expression::Ptr &e) { return e->data_type().id() == duckdb::LogicalTypeId::INTERVAL; }
bool source_timestamp(const Expression::Ptr &e) { return e->data_type() == duckdb::LogicalType::TIMESTAMP_TZ; }
}
Expression::Ptr StringPromotionTypeCoercion::apply(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null StringPromotionTypeCoercion expression");
    if (const auto *arithmetic = dynamic_cast<const BinaryArithmetic *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        if (string(arithmetic->left()) && !interval(arithmetic->right()))
            return expression->with_new_children({cast(arithmetic->left(), duckdb::LogicalType::DOUBLE), arithmetic->right()});
        if (string(arithmetic->right()) && !interval(arithmetic->left()))
            return expression->with_new_children({arithmetic->left(), cast(arithmetic->right(), duckdb::LogicalType::DOUBLE)});
    }
    if (auto equal = Equality::unapply(*expression)) {
        if (string(equal->first) && source_timestamp(equal->second))
            return expression->with_new_children({cast(equal->first, duckdb::LogicalType::TIMESTAMP_TZ), equal->second});
        if (source_timestamp(equal->first) && string(equal->second))
            return expression->with_new_children({equal->first, cast(equal->second, duckdb::LogicalType::TIMESTAMP_TZ)});
    }
    auto comparison = CurrentAccess::get().cast<const BinaryComparison>(expression);
    if (!comparison) return expression;
    if (!common_value()) throw UnsupportedAnalysisPath("StringPromotionTypeCoercion native comparison type service unavailable");
    if (!common_value()(comparison)) return expression;
    // The fixed source asks twice: the guard and the selected body.
    const auto target = common_value()(comparison);
    if (!target || !target->native_type.IsComplete())
        throw std::logic_error("native string promotion common type changed or is incomplete");
    const auto convert = [&](const Expression::Ptr &child) -> Expression::Ptr {
        if (child->data_type() == duckdb::LogicalType::SQLNULL) {
            const auto *literal = dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
            if (!literal || !literal->value().IsNull())
                throw UnsupportedAnalysisPath("StringPromotionTypeCoercion nonliteral NullType elimination is not qualified");
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(target->native_type), target->annotations); }();
        }
        if (AnnotatedType(child->data_type(), child->type_annotations()) == *target) return child;
        return cast(child, target->native_type)->with_target_annotations(target->annotations);
    };
    auto left = convert(comparison->left());
    auto right = convert(comparison->right());
    return expression->with_new_children({std::move(left), std::move(right)});
}
Expression::Rule PromoteStrings::transform() const {
    return [helper = helper()](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (!expression->children_resolved()) return {};
        auto result = helper->apply(expression);
        return result == expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
} // namespace cspark::catalyst
