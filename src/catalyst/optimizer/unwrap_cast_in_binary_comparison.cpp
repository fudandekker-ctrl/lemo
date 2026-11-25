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
#include "lemo/catalyst/optimizer/unwrap_cast_in_binary_comparison.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <limits>
namespace lemo::catalyst {
namespace {
using Expr = Expression::Ptr;
using Id = duckdb::LogicalTypeId;
int signed_width(const duckdb::LogicalType &type) {
    if (type.HasAlias()) return 0;
    switch (type.id()) {
    case Id::TINYINT: return 8;
    case Id::SMALLINT: return 16;
    case Id::INTEGER: return 32;
    case Id::BIGINT: return 64;
    default: return 0;
    }
}
std::pair<int64_t, int64_t> range(int width) {
    switch (width) {
    case 8: return {std::numeric_limits<int8_t>::min(), std::numeric_limits<int8_t>::max()};
    case 16: return {std::numeric_limits<int16_t>::min(), std::numeric_limits<int16_t>::max()};
    case 32: return {std::numeric_limits<int32_t>::min(), std::numeric_limits<int32_t>::max()};
    default: throw std::logic_error("invalid signed widening source width");
    }
}
duckdb::Value narrow_literal(int64_t value, int width) {
    // Called only after the exact signed bounds check; this constructs a
    // constant, it does not execute the removed row conversion in C++.
    switch (width) {
    case 8: return duckdb::Value::TINYINT(static_cast<int8_t>(value));
    case 16: return duckdb::Value::SMALLINT(static_cast<int16_t>(value));
    case 32: return duckdb::Value::INTEGER(static_cast<int32_t>(value));
    default: throw std::logic_error("invalid signed widening literal width");
    }
}
}
Expression::Ptr UnwrapCastInBinaryComparison::unwrap(const Expr &expression) const {
    auto access = CurrentAccess::get();
    const auto comparison = access.cast<const BinaryComparison>(expression);
    if (!comparison || !comparison->binding_matches_input() ||
            !comparison->deterministic() || comparison->throwable()) return expression;
    const bool reversed = bool(access.cast<const Literal>(comparison->left()));
    const auto conversion = access.cast<const Cast>(reversed ? comparison->right() : comparison->left());
    const auto literal = access.cast<const Literal>(reversed ? comparison->left() : comparison->right());
    if (!conversion || !literal || literal->value().IsNull() || !conversion->binding_matches_input() ||
            conversion->is_try_cast() || conversion->child()->foldable()) return expression;
    const auto source = conversion->child();
    const int width = signed_width(source->data_type());
    const int target_width = signed_width(conversion->data_type());
    if (!width || target_width <= width || !conversion->data_type().EqualsIncludingCollation(literal->data_type()) ||
            !conversion->native_binding()->safe_numeric_widening) return expression;
    const bool eq = bool(access.cast<const EqualTo>(comparison));
    const bool safe = bool(access.cast<const EqualNullSafe>(comparison));
    const bool gt = bool(access.cast<const GreaterThan>(comparison));
    const bool ge = bool(access.cast<const GreaterThanOrEqual>(comparison));
    const bool lt = bool(access.cast<const LessThan>(comparison));
    const bool le = bool(access.cast<const LessThanOrEqual>(comparison));
    if (!eq && !safe && !gt && !ge && !lt && !le) return expression;
    const auto bounds = range(width);
    const int64_t value = literal->value().GetValue<int64_t>();
    if (value < bounds.first || value > bounds.second) {
        if (safe) return Literal::false_literal();
        const bool source_greater = reversed ? (lt || le) : (gt || ge);
        const bool source_less = reversed ? (gt || ge) : (lt || le);
        const bool truth = (source_greater && value < bounds.first) || (source_less && value > bounds.second);
        const auto missing = NodeFactory<Literal>::make(access, duckdb::Value(duckdb::LogicalType::BOOLEAN));
        // Spark's trueIfNotNull/falseIfNotNull, preserving one source use.
        if (truth) return NodeFactory<Or>::make(access, NodeFactory<IsNotNull>::make(access, source), missing);
        return NodeFactory<And>::make(access, NodeFactory<IsNull>::make(access, source), missing);
    }
    const auto narrowed = NodeFactory<Literal>::make(access, narrow_literal(value, width));
    const auto request = access.cast<const BinaryComparison>(comparison->with_new_children(
        reversed ? Expression::Children{narrowed, source} : Expression::Children{source, narrowed}));
    const auto bind = binder();
    if (!bind) throw std::logic_error("UnwrapCastInBinaryComparison requires native comparison binding");
    const auto result = bind(request);
    if (!result || typeid(*result) != typeid(*comparison) || !result->binding_matches_input() ||
            result->left() != request->left() || result->right() != request->right() ||
            !result->resolved() || !result->deterministic() || result->throwable())
        throw std::logic_error("UnwrapCastInBinaryComparison received incompatible native binding");
    return result;
}
LogicalPlan::Ptr UnwrapCastInBinaryComparison::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null UnwrapCastInBinaryComparison plan");
    const auto relevant = [](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::BINARY_COMPARISON); };
    return plan->transform_with_pruning(relevant, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        return node->transform_expressions_up_with_pruning(relevant, rule_id(),
            [&](const Expr &expression) -> std::optional<Expr> { return unwrap(expression); });
    });
}
} // namespace lemo::catalyst
