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
#include "cspark/catalyst/expressions/literal.hpp"
#include <duckdb/planner/expression/bound_constant_expression.hpp>

#include <type_traits>

namespace cspark::catalyst {
Literal::Prepared Literal::prepare(duckdb::Value &&value) {
    auto origin = capture_origin();
    auto children = LeafLike<Expression>::prepare_children(Children{});
    // Keep the original single-argument precedence: native annotations before
    // Value domain validation. All fallible work precedes the consuming ctor.
    auto annotations = TypeAnnotations::native_empty(value.type());
    if (!value.IsValid()) throw std::invalid_argument("Literal requires a valid DuckDB Value");
    return {std::move(origin), std::move(children), std::move(value), std::move(annotations)};
}
Literal::Prepared Literal::prepare(duckdb::Value &&value, TypeAnnotationsPtr &&annotations) {
    auto origin = capture_origin();
    auto children = LeafLike<Expression>::prepare_children(Children{});
    validate_type_annotations(value.type(), annotations);
    if (!value.IsValid()) throw std::invalid_argument("Literal requires a valid DuckDB Value");
    return {std::move(origin), std::move(children), std::move(value), std::move(annotations)};
}
Literal::Literal(duckdb::Value value) : Literal(prepare(std::move(value))) {}
Literal::Literal(duckdb::Value value, TypeAnnotationsPtr annotations)
    : Literal(prepare(std::move(value), std::move(annotations))) {}
Literal::Literal(Prepared &&prepared) noexcept
    : LeafExpression(std::move(prepared.origin), std::move(prepared.children)),
      value_(std::move(prepared.value)), annotations_(std::move(prepared.annotations)) {
    // DuckDB 2.0.0 Value.hpp and value.cpp:184-187: moves of type_/value_info_
    // and a scalar tag/union copy, with an explicit noexcept contract.
    static_assert(std::is_nothrow_move_constructible_v<duckdb::Value>);
    static_assert(std::is_nothrow_move_constructible_v<PreparedOrigin>);
    static_assert(std::is_nothrow_move_constructible_v<LeafLike<Expression>::PreparedChildren>);
    static_assert(std::is_nothrow_move_constructible_v<TypeAnnotationsPtr>);
}
bool Literal::same_parameters(const Expression &other) const {
    const auto &right = static_cast<const Literal &>(other);
    // Constants must have the same representation, including nested VARIANT
    // payload types; SQL value equality alone is insufficient for substitution.
    return same_type_annotations(annotations_, right.annotations_) &&
        duckdb::BoundConstantExpression(value_).Equals(duckdb::BoundConstantExpression(right.value_));
}
size_t Literal::parameter_hash() const {
    return static_cast<size_t>(duckdb::BoundConstantExpression(value_).Hash()) ^ type_annotations_hash(annotations_);
}
Expression::Ptr Literal::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("Literal leaf arity");
    return std::make_shared<Literal>(value_, annotations_);
}
std::vector<TreePattern> Literal::node_patterns() const {
    if (value_.IsNull()) return {TreePattern::LITERAL, TreePattern::NULL_LITERAL};
    if (value_.type().id() == duckdb::LogicalTypeId::BOOLEAN) return {TreePattern::LITERAL, TreePattern::TRUE_OR_FALSE_LITERAL};
    return {TreePattern::LITERAL};
}
std::string Literal::code_arguments() const { return quote_json(value_.ToString()) + ", " + quote_json(value_.type().ToString()); }
AnyTreeNode::JsonFields Literal::json_fields() const {
    return {{"value", value_.IsNull() ? "null" : quote_json(value_.ToString())}, {"dataType", quote_json(value_.type().ToString())}};
}
const std::shared_ptr<const Literal> &Literal::true_literal() {
    static const auto literal = std::make_shared<const Literal>(duckdb::Value::BOOLEAN(true)); return literal;
}
const std::shared_ptr<const Literal> &Literal::false_literal() {
    static const auto literal = std::make_shared<const Literal>(duckdb::Value::BOOLEAN(false)); return literal;
}
std::optional<int32_t> IntegerLiteral::unapply(const Expression &expression) {
    const auto *literal=dynamic_cast<const Literal *>(&expression);
    if (!literal || literal->value().IsNull() || !literal->data_type().EqualsIncludingCollation(duckdb::LogicalType::INTEGER)) return {};
    return literal->value().GetValue<int32_t>();
}
} // namespace cspark::catalyst
