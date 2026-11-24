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
#include "cspark/catalyst/analysis/ansi_string_promotion_type_coercion.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/expressions/datetime_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
namespace cspark::catalyst {
namespace { bool string(const Expression::Ptr &e) { return e->data_type().id() == duckdb::LogicalTypeId::VARCHAR; } }
std::optional<AnnotatedType> AnsiStringPromotionTypeCoercion::find_wider_type_for_string(const AnnotatedType &left, const AnnotatedType &right) const {
    if (!wider_value()) throw UnsupportedAnalysisPath("ANSI string wider-type service unavailable");
    return wider_value()(left, right);
}
std::optional<AnnotatedType> AnsiStringPromotionTypeCoercion::find_wider_type_for_string(const PlanningBorrow<const BinaryOperator> &expression) const {
    if (!expression) throw std::invalid_argument("null ANSI string binary expression");
    if (!binary_value()) throw UnsupportedAnalysisPath("ANSI string binary-type service unavailable");
    return binary_value()(expression);
}
Expression::Ptr AnsiStringPromotionTypeCoercion::apply(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null AnsiStringPromotionTypeCoercion expression");
    if (auto binary = CurrentAccess::get().cast<const BinaryOperator>(expression)) {
        if (find_wider_type_for_string(binary)) {
            auto target = find_wider_type_for_string(binary);
            if (!target || !target->native_type.IsComplete()) throw std::logic_error("ANSI string target changed or is incomplete");
            const auto convert = [&](const Expression::Ptr &child) -> Expression::Ptr {
                if (child->data_type() == duckdb::LogicalType::SQLNULL) {
                    const auto *literal = dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
                    if (!literal || !literal->value().IsNull()) throw UnsupportedAnalysisPath("ANSI string nonliteral NullType elimination is not qualified");
                    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(target->native_type), target->annotations); }();
                }
                if (AnnotatedType(child->data_type(), child->type_annotations()) == *target) return child;
                return cast(child, target->native_type)->with_target_annotations(target->annotations);
            };
            auto left = convert(binary->left());
            auto right = convert(binary->right());
            return expression->with_new_children({std::move(left), std::move(right)});
        }
    }
    if (const auto *abs = dynamic_cast<const Abs *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); abs && string(abs->child())) {
        auto result = CurrentOrigin::with_origin(expression->origin(), [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<Abs>::make(access, cast(abs->child(), duckdb::LogicalType::DOUBLE), abs->fail_on_error()); }(); });
        result->copy_tags_from(*expression);
        return result;
    }
    if (const auto *minus = dynamic_cast<const UnaryMinus *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); minus && string(minus->child()))
        return expression->with_new_children({cast(minus->child(), duckdb::LogicalType::DOUBLE)});
    if (const auto *positive = dynamic_cast<const UnaryPositive *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); positive && string(positive->child())) {
        auto result = CurrentOrigin::with_origin(expression->origin(), [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<UnaryPositive>::make(access, cast(positive->child(), duckdb::LogicalType::DOUBLE)); }(); });
        result->copy_tags_from(*expression);
        return result;
    }
    if (dynamic_cast<const DateAdd *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const DateSub *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        const auto &children = expression->children();
        if (string(children[0])) return expression->with_new_children({cast(children[0], duckdb::LogicalType::DATE), children[1]});
        if (string(children[1])) return expression->with_new_children({children[0], cast(children[1], duckdb::LogicalType::INTEGER)});
    }
    // SubtractDates, TimeAdd and SubtractTimestamps require their permanent
    // nodes. Their construction/resolution remains explicitly unsupported.
    return expression;
}
Expression::Rule AnsiPromoteStrings::transform() const {
    return [helper = helper()](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (!expression->children_resolved()) return {};
        auto result = helper->apply(expression);
        return result == expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
} // namespace cspark::catalyst
