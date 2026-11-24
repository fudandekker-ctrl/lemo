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
#include "cspark/catalyst/analysis/conditional_type_coercion.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
namespace cspark::catalyst {
namespace {
AnnotatedType type_of(const Expression::Ptr &expression) { return {expression->data_type(), expression->type_annotations()}; }
bool same_type(const AnnotatedType &left, const AnnotatedType &right, const FieldNameEquality &names) {
    return same_type_ignoring_nullability_and_metadata(left.native_type, left.annotations, right.native_type, right.annotations, names);
}
void require_complete(const AnnotatedType &type) {
    if (!type.native_type.IsComplete()) throw std::logic_error("native conditional coercion returned incomplete common type");
}
}
Expression::Ptr IfTypeCoercion::apply(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null IfTypeCoercion expression");
    const auto *conditional = dynamic_cast<const If *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (!conditional) return expression;
    const auto left = type_of(conditional->true_value()), right = type_of(conditional->false_value());
    if (!same_type(left, right, names_equal_value())) {
        if (!wider_value()) throw UnsupportedAnalysisPath("IfTypeCoercion native wider-type service unavailable");
        const auto common = wider_value()(conditional->true_value(), conditional->false_value());
        if (!common) return expression;
        require_complete(*common);
        const auto convert = [&](const Expression::Ptr &child, const AnnotatedType &type) -> Expression::Ptr {
            if (same_type(type, *common, names_equal_value())) return child;
            return cast(child, common->native_type)->with_target_annotations(common->annotations);
        };
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<If>::make(access, conditional->predicate(), convert(conditional->true_value(), left), convert(conditional->false_value(), right)); }();
    }
    if (conditional->predicate()->data_type().id() == duckdb::LogicalTypeId::SQLNULL) {
        if (const auto *literal = dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = conditional->predicate(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); literal && literal->value().IsNull())
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<If>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(duckdb::LogicalType::BOOLEAN)); }(), conditional->true_value(), conditional->false_value()); }();
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<If>::make(access, cast(conditional->predicate(), duckdb::LogicalType::BOOLEAN), conditional->true_value(), conditional->false_value()); }();
    }
    return expression;
}
Expression::Ptr CaseWhenTypeCoercion::apply(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null CaseWhenTypeCoercion expression");
    const auto *conditional = dynamic_cast<const CaseWhen *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (!conditional) return expression;
    std::vector<AnnotatedType> types;
    for (const auto &branch : conditional->branches()) types.emplace_back(branch.second->data_type(), branch.second->type_annotations());
    if (conditional->else_value()) types.emplace_back(conditional->else_value()->data_type(), conditional->else_value()->type_annotations());
    if (types.size() <= 1 || std::all_of(types.begin() + 1, types.end(), [&](const auto &type) { return same_type(types[0], type, names_equal_value()); })) return expression;
    if (!wider_value()) throw UnsupportedAnalysisPath("CaseWhenTypeCoercion native wider-common-type service unavailable");
    Expression::Children values;
    for (const auto &branch : conditional->branches()) values.push_back(branch.second);
    if (conditional->else_value()) values.push_back(conditional->else_value());
    const auto common = wider_value()(values, bool(conditional->else_value()));
    if (!common) return expression;
    require_complete(*common);
    const auto convert = [&](const Expression::Ptr &child) -> Expression::Ptr {
        if (same_type(type_of(child), *common, names_equal_value())) return child;
        return cast(child, common->native_type)->with_target_annotations(common->annotations);
    };
    auto branches = conditional->branches();
    for (auto &branch : branches) branch.second = convert(branch.second);
    auto fallback = conditional->else_value() ? convert(conditional->else_value()) : Expression::Ptr{};
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<CaseWhen>::make(access, std::move(branches), std::move(fallback)); }();
}
Expression::Rule IfCoercion::transform() const {
    return [helper = helper()](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (!expression->children_resolved()) return {};
        auto result = helper->apply(expression);
        return result == expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
Expression::Rule CaseWhenCoercion::transform() const {
    return [helper = helper()](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (dynamic_cast<const CaseWhen *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !expression->children_resolved()) return {};
        auto result = helper->apply(expression);
        return result == expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
} // namespace cspark::catalyst
