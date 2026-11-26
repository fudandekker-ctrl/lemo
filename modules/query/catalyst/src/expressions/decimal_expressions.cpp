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
#include "lemo/catalyst/expressions/decimal_expressions.hpp"
namespace lemo::catalyst {
namespace {
bool binding_matches(const Expression::Ptr &child, const PlanningBorrow<const NativeScalarFunction> &function,
        const duckdb::LogicalType &result) {
    if (!child || !child->resolved() || !function || !function->result_type().native_type.EqualsIncludingCollation(result) ||
        function->result_type().annotations) return false;
    const auto inputs = function->input_types();
    return inputs.size() == 1 && inputs[0] == AnnotatedType(child->data_type(), child->type_annotations());
}
bool same_function(const PlanningBorrow<const NativeScalarFunction> &a, const PlanningBorrow<const NativeScalarFunction> &b) {
    return a && b ? a->equals(*b) : !a && !b;
}
}
bool UnscaledValue::binding_matches_input() const {
    return function() && function()->kind() == NativeDecimalPrimitive::UnscaledValue && child()->resolved() &&
        child()->data_type().id() == duckdb::LogicalTypeId::DECIMAL && binding_matches(child(), function(), data_type());
}
TypeCheckResult UnscaledValue::check_input_data_types() const {
    return binding_matches_input() ? TypeCheckResult{} : TypeCheckResult{TypeCheckResult::Kind::Failure, "UnscaledValue requires native decimal binding", {}};
}
bool UnscaledValue::same_parameters(const Expression &expression) const {
    return same_function(function(), static_cast<const UnscaledValue &>(expression).function());
}
bool MakeDecimal::binding_matches_input() const {
    return function() && function()->kind() == NativeDecimalPrimitive::MakeDecimal &&
        function()->precision() == precision() && function()->scale() == scale() &&
        function()->null_on_overflow() == null_on_overflow() && binding_matches(child(), function(), data_type());
}
TypeCheckResult MakeDecimal::check_input_data_types() const {
    return binding_matches_input() ? TypeCheckResult{} : TypeCheckResult{TypeCheckResult::Kind::Failure, "MakeDecimal requires native unscaled binding", {}};
}
bool MakeDecimal::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const MakeDecimal &>(expression);
    return precision() == other.precision() && scale() == other.scale() && null_on_overflow() == other.null_on_overflow() &&
        same_function(function(), other.function());
}
} // namespace lemo::catalyst
