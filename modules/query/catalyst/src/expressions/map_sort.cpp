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
#include "lemo/catalyst/expressions/map_sort.hpp"

namespace lemo::catalyst {
namespace {
bool same_definition(const execution::PlanningBorrow<const NativeMapFunctionDefinition> &left,
                     const execution::PlanningBorrow<const NativeMapFunctionDefinition> &right) {
    return bool(left) == bool(right) && (!left || (left->kind() == right->kind() && left->equals(*right)));
}
bool array_input(const duckdb::LogicalType &type) {
    return type.id() == duckdb::LogicalTypeId::LIST ||
        (type.id() == duckdb::LogicalTypeId::ARRAY && !duckdb::ArrayType::IsAnySize(type));
}
bool array_inputs(const MapFromArrays &expression) {
    return array_input(expression.left()->data_type()) && array_input(expression.right()->data_type());
}
duckdb::LogicalType array_element_type(const duckdb::LogicalType &type) {
    return type.id() == duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type) :
        duckdb::ArrayType::GetChildType(type);
}
}
bool MapSort::binding_matches_input() const {
    if (!this->definition() || this->definition()->kind() != NativeMapFunctionKind::Sort || !child()->resolved() ||
        child()->data_type().id() != duckdb::LogicalTypeId::MAP) return false;
    const auto arguments = this->definition()->input_types();
    const AnnotatedType expected(child()->data_type(), child()->type_annotations());
    return arguments.size() == 1 && arguments[0] == expected && this->definition()->result_type() == expected;
}
TypeCheckResult MapSort::check_input_data_types() const {
    if (child()->data_type().id() != duckdb::LogicalTypeId::MAP)
        return {TypeCheckResult::Kind::DataTypeMismatch, "UNEXPECTED_INPUT_TYPE", {{"requiredType", "MAP"}}};
    if (!binding_matches_input())
        return {TypeCheckResult::Kind::Failure, "MapSort requires native key-order binding for current input", {}};
    return {};
}
bool MapSort::nullable() const {
    return !binding_matches_input() || this->definition()->result_nullable() || child()->nullable();
}
bool MapSort::deterministic() const {
    return binding_matches_input() && this->definition()->deterministic() && child()->deterministic();
}
bool MapSort::foldable() const {
    return binding_matches_input() && this->definition()->deterministic() && child()->foldable();
}
bool MapSort::throwable() const {
    return !binding_matches_input() || this->definition()->throwable() || child()->throwable();
}
bool MapSort::same_parameters(const Expression &other) const {
    return same_definition(this->definition(), static_cast<const MapSort &>(other).definition());
}
duckdb::LogicalType MapFromArrays::data_type() const {
    if (!array_inputs(*this)) throw std::invalid_argument("MapFromArrays requires native LIST or fixed ARRAY inputs");
    return duckdb::LogicalType::MAP(array_element_type(left()->data_type()),
                                    array_element_type(right()->data_type()));
}
TypeAnnotationsPtr MapFromArrays::type_annotations() const {
    const auto type = data_type();
    const auto keys = left()->type_annotations(), values = right()->type_annotations();
    return TypeAnnotations::map(type, !values || values->contains_null().value_or(true),
        keys ? keys->children().at(0) : TypeAnnotationsPtr{}, values ? values->children().at(0) : TypeAnnotationsPtr{});
}
bool MapFromArrays::binding_matches_input() const {
    if (!this->definition() || this->definition()->kind() != NativeMapFunctionKind::FromArrays || !children_resolved() || !array_inputs(*this)) return false;
    const auto arguments = this->definition()->input_types();
    return arguments.size() == 2 && arguments[0] == AnnotatedType(left()->data_type(), left()->type_annotations()) &&
        arguments[1] == AnnotatedType(right()->data_type(), right()->type_annotations()) &&
        this->definition()->result_type() == AnnotatedType(data_type(), type_annotations());
}
TypeCheckResult MapFromArrays::check_input_data_types() const {
    if (!array_inputs(*this))
        return {TypeCheckResult::Kind::DataTypeMismatch, "MapFromArrays requires native LIST or fixed ARRAY inputs", {}};
    if (!binding_matches_input())
        return {TypeCheckResult::Kind::Failure, "MapFromArrays requires native construction binding for current inputs", {}};
    return {};
}
bool MapFromArrays::nullable() const {
    return !binding_matches_input() || this->definition()->result_nullable() || left()->nullable() || right()->nullable();
}
bool MapFromArrays::deterministic() const {
    return binding_matches_input() && this->definition()->deterministic() && left()->deterministic() && right()->deterministic();
}
bool MapFromArrays::foldable() const {
    return binding_matches_input() && this->definition()->deterministic() && left()->foldable() && right()->foldable();
}
bool MapFromArrays::throwable() const {
    return !binding_matches_input() || this->definition()->throwable() || left()->throwable() || right()->throwable();
}
bool MapFromArrays::same_parameters(const Expression &other) const {
    return same_definition(this->definition(), static_cast<const MapFromArrays &>(other).definition());
}
} // namespace lemo::catalyst
