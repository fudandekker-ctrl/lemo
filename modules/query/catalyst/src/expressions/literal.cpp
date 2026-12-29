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
#include "lemo/catalyst/expressions/literal.hpp"
#include <duckdb/planner/expression/bound_constant_expression.hpp>

#include <type_traits>

namespace lemo::catalyst {
Literal::Prepared Literal::prepare(PlanningOwnerAccess &access, duckdb::Value value) {
    auto origin = capture_origin();
    auto children = LeafLike<Expression>::prepare_children(access, Children{});
    auto annotations = TypeAnnotations::native_empty(value.type());
    if (!value.IsValid()) throw std::invalid_argument("Literal requires a valid DuckDB Value");
    return {{std::move(origin), std::move(children), Fields(std::make_tuple(
        qualify_native(std::move(value)), qualify_native(std::move(annotations))))}};
}
Literal::Prepared Literal::prepare(PlanningOwnerAccess &access, duckdb::Value value, TypeAnnotationsPtr annotations) {
    auto origin = capture_origin();
    auto children = LeafLike<Expression>::prepare_children(access, Children{});
    validate_type_annotations(value.type(), annotations);
    if (!value.IsValid()) throw std::invalid_argument("Literal requires a valid DuckDB Value");
    return {{std::move(origin), std::move(children), Fields(std::make_tuple(
        qualify_native(std::move(value)), qualify_native(std::move(annotations))))}};
}
Literal::Literal(PlanningOwnerAccess &access, GCArgs &&prepared) noexcept
    : LeafExpression(access, std::move(prepared.origin), std::move(prepared.children)), fields_(std::move(prepared.fields)) {
    static_assert(std::is_nothrow_move_constructible_v<Fields>);
}
bool Literal::same_parameters(const Expression &other) const {
    const auto &right = static_cast<const Literal &>(other);
    // Constants must have the same representation, including nested VARIANT
    // payload types; SQL value equality alone is insufficient for substitution.
    return same_type_annotations(stored_annotations(), right.stored_annotations()) &&
        duckdb::BoundConstantExpression(stored_value()).Equals(duckdb::BoundConstantExpression(right.stored_value()));
}
size_t Literal::parameter_hash() const {
    return static_cast<size_t>(duckdb::BoundConstantExpression(stored_value()).Hash()) ^ type_annotations_hash(stored_annotations());
}
Expression::Ptr Literal::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("Literal leaf arity");
    auto access = execution::CurrentAccess::get();
    return access.cast<const Expression>(NodeFactory<Literal>::make(access, stored_value(), stored_annotations()));
}
std::vector<TreePattern> Literal::node_patterns() const {
    if (stored_value().IsNull()) return {TreePattern::LITERAL, TreePattern::NULL_LITERAL};
    if (stored_value().type().id() == duckdb::LogicalTypeId::BOOLEAN) return {TreePattern::LITERAL, TreePattern::TRUE_OR_FALSE_LITERAL};
    return {TreePattern::LITERAL};
}
std::string Literal::code_arguments() const { return quote_json(stored_value().ToString()) + ", " + quote_json(stored_value().type().ToString()); }
AnyTreeNode::JsonFields Literal::json_fields() const {
    return {{"value", stored_value().IsNull() ? "null" : quote_json(stored_value().ToString())}, {"dataType", quote_json(stored_value().type().ToString())}};
}
execution::PlanningBorrow<const Literal> Literal::null_for(const Expression &expression) {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<Literal>::make(access, duckdb::Value(expression.data_type()), expression.type_annotations());
}
execution::PlanningBorrow<const Literal> Literal::true_literal() {
    auto access = execution::CurrentAccess::get();
    return access.host_service<Literal>("lemo.catalyst.Literal.true", [](PlanningOwnerAccess &owner) {
        return NodeFactory<Literal>::make(owner, duckdb::Value::BOOLEAN(true));
    });
}
execution::PlanningBorrow<const Literal> Literal::false_literal() {
    auto access = execution::CurrentAccess::get();
    return access.host_service<Literal>("lemo.catalyst.Literal.false", [](PlanningOwnerAccess &owner) {
        return NodeFactory<Literal>::make(owner, duckdb::Value::BOOLEAN(false));
    });
}
std::optional<int32_t> IntegerLiteral::unapply(const Expression &expression) {
    const auto *literal=dynamic_cast<const Literal *>(&expression);
    if (!literal || literal->value().IsNull() || !literal->data_type().EqualsIncludingCollation(duckdb::LogicalType::INTEGER)) return {};
    return literal->value().GetValue<int32_t>();
}
} // namespace lemo::catalyst
