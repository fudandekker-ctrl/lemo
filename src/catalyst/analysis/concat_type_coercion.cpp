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
#include "cspark/catalyst/analysis/concat_type_coercion.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/collection_operations.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
namespace cspark::catalyst {
Expression::Ptr ConcatTypeCoercion::apply(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null ConcatTypeCoercion expression");
    const auto *concat = dynamic_cast<const Concat *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (!concat || concat->children().empty()) return expression;
    if (!concat_binary_as_string_value()) {
        bool all_binary = true;
        // Scala map(dataType).forall is eager; read all types before casting.
        for (const auto &child : concat->children()) {
            const auto type = child->data_type();
            all_binary = (type == duckdb::LogicalType::BLOB) && all_binary;
        }
        if (all_binary) return expression;
    }
    if (!implicit_cast_value()) throw UnsupportedAnalysisPath("ConcatTypeCoercion native string-cast service unavailable");
    const auto target = NativeInputType::exact(duckdb::LogicalType::VARCHAR);
    const auto original_children = concat->children();
    Expression::Children children(original_children.begin(), original_children.end());
    for (auto &child : children) {
        const auto replacement = implicit_cast_value()(child, target);
        if (!replacement) continue;
        if (!*replacement) throw std::logic_error("native Concat implicit cast returned null expression");
        if ((*replacement)->fast_equals(*child) && target.accepts_type(child->data_type())) continue;
        const auto *converted = dynamic_cast<const Cast *>(&**replacement);
        if (!converted || !converted->child()->fast_equals(*child) || converted->mode() != CastMode::Native ||
            !converted->resolved() || !converted->binding_matches_input() || !target.accepts_type(converted->data_type()))
            throw std::logic_error("native Concat implicit cast returned an incompatible descriptor");
        child = *replacement;
    }
    // Retain the C++-only Operator/Function identity. Signature validation and
    // explicit native preparation handle any stale definition after rewrites.
    return concat->with_new_children(std::move(children));
}
Expression::Rule ConcatCoercion::transform() const {
    return [helper = helper()](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (dynamic_cast<const Concat *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !expression->children_resolved()) return {};
        auto result = helper->apply(expression);
        return result == expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
} // namespace cspark::catalyst
