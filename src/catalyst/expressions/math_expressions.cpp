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
#include "cspark/catalyst/expressions/math_expressions.hpp"
#include <array>
namespace cspark::catalyst {
const char *unary_math_source_name(UnaryMathKind kind) {
    static constexpr std::array<const char *, 29> names{{"ACOS", "ASIN", "ATAN", "CBRT", "CEIL", "COS", "SEC", "COSH", "ACOSH", "EXP", "EXPM1", "FLOOR", "LOG", "LOG2", "LOG10", "LOG1P", "ROUND", "SIGNUM", "SIN", "CSC", "SINH", "ASINH", "SQRT", "TAN", "COT", "TANH", "ATANH", "DEGREES", "RADIANS"}};
    const auto index = static_cast<size_t>(kind);
    if (index >= names.size()) throw std::invalid_argument("invalid unary math kind");
    return names[index];
}
bool UnaryMathExpression::binding_matches_input() const {
    return function() && child()->resolved() && function()->kind() == kind() &&
        function()->input_types() == std::vector<AnnotatedType>{{child()->data_type(), child()->type_annotations()}};
}
execution::PlanningBorrow<const UnaryMathExpression> UnaryMathExpression::with_native_definition(Definition definition) const {
    auto result = rebuild(child(), std::move(definition)); result->copy_tags_from(*this); return result;
}
TypeCheckResult UnaryMathExpression::check_input_data_types() const {
    const auto result = Base::check_input_data_types(); if (result.is_failure()) return result;
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure,"NATIVE_UNARY_MATH_NOT_BOUND",{}};
    return {};
}
duckdb::LogicalType UnaryMathExpression::data_type() const {
    if (!binding_matches_input()) throw std::logic_error("NATIVE_UNARY_MATH_NOT_BOUND");
    return function()->result_type().native_type;
}
TypeAnnotationsPtr UnaryMathExpression::type_annotations() const { return binding_matches_input() ? function()->result_type().annotations : nullptr; }
bool UnaryMathExpression::null_intolerant() const { return binding_matches_input() && function()->null_intolerant(); }
bool UnaryMathExpression::deterministic() const { return binding_matches_input() && function()->deterministic() && child()->deterministic(); }
bool UnaryMathExpression::foldable() const { return deterministic() && child()->foldable(); }
bool UnaryMathExpression::throwable() const { return !binding_matches_input() || function()->throwable() || child()->throwable(); }
std::string UnaryMathExpression::pretty_name() const {
    return get_tag_value(FUNC_ALIAS).value_or(kind() == UnaryMathKind::Log ? "ln" : kind() == UnaryMathKind::Rint ? "rint" : unary_math_source_name(kind()));
}
std::string UnaryMathExpression::func_name() const {
    auto result = std::string(unary_math_source_name(kind()));
    for (auto &c : result) if (c >= 'A' && c <= 'Z') c = static_cast<char>(c + ('a' - 'A'));
    return result;
}
bool UnaryMathExpression::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const UnaryMathExpression &>(expression);
    return bool(function()) == bool(other.function()) && (!function() || function()->equals(*other.function()));
}
size_t UnaryMathExpression::parameter_hash() const { return function() ? function()->hash_code() : 0; }
const char *binary_math_source_name(BinaryMathKind kind) {
    switch (kind) {
    case BinaryMathKind::Atan2: return "ATAN2";
    case BinaryMathKind::Pow: return "POWER";
    case BinaryMathKind::Hypot: return "HYPOT";
    case BinaryMathKind::Logarithm: return "LOG";
    }
    throw std::invalid_argument("invalid binary math kind");
}
bool LeafMathExpression::binding_matches_input() const {
    return function() && function()->kind() == kind() && function()->input_types().empty() && !function()->result_nullable();
}
execution::PlanningBorrow<const LeafMathExpression> LeafMathExpression::with_native_definition(Definition definition) const {
    auto result = rebuild(std::move(definition)); result->copy_tags_from(*this); return result;
}
Expression::Ptr LeafMathExpression::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("leaf math has no children");
    return rebuild(function());
}
TypeCheckResult LeafMathExpression::check_input_data_types() const {
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "NATIVE_LEAF_MATH_NOT_BOUND", {}};
    return {};
}
duckdb::LogicalType LeafMathExpression::data_type() const {
    if (!binding_matches_input()) throw std::logic_error("NATIVE_LEAF_MATH_NOT_BOUND");
    return function()->result_type().native_type;
}
TypeAnnotationsPtr LeafMathExpression::type_annotations() const { return binding_matches_input() ? function()->result_type().annotations : nullptr; }
bool LeafMathExpression::deterministic() const { return binding_matches_input() && function()->deterministic(); }
bool LeafMathExpression::throwable() const { return !binding_matches_input() || function()->throwable(); }
bool LeafMathExpression::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const LeafMathExpression &>(expression);
    return bool(function()) == bool(other.function()) && (!function() || function()->equals(*other.function()));
}
size_t LeafMathExpression::parameter_hash() const { return function() ? function()->hash_code() : 0; }
bool BinaryMathExpression::natural_log() const {
    auto access = execution::CurrentAccess::get();
    return kind() == BinaryMathKind::Logarithm && bool(access.cast<const EulerNumber>(left()));
}
bool BinaryMathExpression::binding_matches_input() const {
    return function() && children_resolved() && function()->kind() == kind() && function()->natural_log() == natural_log() &&
        function()->input_types() == std::vector<AnnotatedType>{{left()->data_type(),left()->type_annotations()},{right()->data_type(),right()->type_annotations()}};
}
execution::PlanningBorrow<const BinaryMathExpression> BinaryMathExpression::with_native_definition(Definition definition) const {
    auto result = rebuild(left(), right(), std::move(definition)); result->copy_tags_from(*this); return result;
}
TypeCheckResult BinaryMathExpression::check_input_data_types() const {
    const auto result = Base::check_input_data_types(); if (result.is_failure()) return result;
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure,"NATIVE_BINARY_MATH_NOT_BOUND",{}};
    return {};
}
duckdb::LogicalType BinaryMathExpression::data_type() const {
    if (!binding_matches_input()) throw std::logic_error("NATIVE_BINARY_MATH_NOT_BOUND");
    return function()->result_type().native_type;
}
TypeAnnotationsPtr BinaryMathExpression::type_annotations() const { return binding_matches_input() ? function()->result_type().annotations : nullptr; }
bool BinaryMathExpression::nullable() const { return !binding_matches_input() || function()->result_nullable() || left()->nullable() || right()->nullable(); }
bool BinaryMathExpression::null_intolerant() const { return binding_matches_input() && function()->null_intolerant(); }
bool BinaryMathExpression::deterministic() const { return binding_matches_input() && function()->deterministic() && left()->deterministic() && right()->deterministic(); }
bool BinaryMathExpression::foldable() const { return deterministic() && left()->foldable() && right()->foldable(); }
bool BinaryMathExpression::throwable() const { return !binding_matches_input() || function()->throwable() || left()->throwable() || right()->throwable(); }
bool BinaryMathExpression::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const BinaryMathExpression &>(expression);
    return bool(function()) == bool(other.function()) && (!function() || function()->equals(*other.function()));
}
size_t BinaryMathExpression::parameter_hash() const { return function() ? function()->hash_code() : 0; }
bool Factorial::binding_matches_input() const {
    return function() && child()->resolved() && function()->input_types() == std::vector<AnnotatedType>{{child()->data_type(), child()->type_annotations()}};
}
execution::PlanningBorrow<const Factorial> Factorial::with_native_definition(Definition definition) const {
    auto access = execution::CurrentAccess::get();
    auto result = CurrentOrigin::with_origin(origin(), [&] { return NodeFactory<Factorial>::make(access, child(),std::move(definition)); });
    result->copy_tags_from(*this); return result;
}
TypeCheckResult Factorial::check_input_data_types() const {
    const auto result = Base::check_input_data_types(); if (result.is_failure()) return result;
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure,"NATIVE_FACTORIAL_NOT_BOUND",{}};
    return {};
}
duckdb::LogicalType Factorial::data_type() const {
    if (!binding_matches_input()) throw std::logic_error("NATIVE_FACTORIAL_NOT_BOUND");
    return function()->result_type().native_type;
}
TypeAnnotationsPtr Factorial::type_annotations() const { return binding_matches_input() ? function()->result_type().annotations : nullptr; }
bool Factorial::null_intolerant() const { return binding_matches_input(); }
bool Factorial::deterministic() const { return binding_matches_input() && function()->deterministic() && child()->deterministic(); }
bool Factorial::foldable() const { return deterministic() && child()->foldable(); }
bool Factorial::throwable() const { return !binding_matches_input() || function()->throwable() || child()->throwable(); }
bool Factorial::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const Factorial &>(expression);
    return bool(function()) == bool(other.function()) && (!function() || function()->equals(*other.function()));
}
size_t Factorial::parameter_hash() const { return function() ? function()->hash_code() : 0; }
bool Bin::binding_matches_input() const {
    return function() && function()->kind()==BinHexKind::Bin && child()->resolved() &&
        function()->input_types()==std::vector<AnnotatedType>{{child()->data_type(),child()->type_annotations()}};
}
execution::PlanningBorrow<const Bin> Bin::with_native_definition(Definition definition) const {
    auto access = execution::CurrentAccess::get();
    auto result=CurrentOrigin::with_origin(origin(),[&] { return NodeFactory<Bin>::make(access, child(),std::move(definition)); });
    result->copy_tags_from(*this); return result;
}
ExpectsInputTypes::InputTypes Bin::input_types() const {
    return {NativeInputType::one_of({NativeInputType::numeric(),NativeInputType::string(),
        NativeInputType::exact(duckdb::LogicalType::BLOB),NativeInputType::exact(duckdb::LogicalType::BIGNUM)})};
}
TypeCheckResult Bin::check_input_data_types() const {
    const auto result=Base::check_input_data_types(); if (result.is_failure()) return result;
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure,"NATIVE_BIN_NOT_BOUND",{}};
    return {};
}
duckdb::LogicalType Bin::data_type() const {
    if (!binding_matches_input()) throw std::logic_error("NATIVE_BIN_NOT_BOUND");
    return function()->result_type().native_type;
}
TypeAnnotationsPtr Bin::type_annotations() const { return binding_matches_input()?function()->result_type().annotations:nullptr; }
bool Bin::nullable() const { return !binding_matches_input() || function()->result_nullable() || child()->nullable(); }
bool Bin::null_intolerant() const { return binding_matches_input() && function()->null_intolerant(); }
bool Bin::deterministic() const { return binding_matches_input() && function()->deterministic() && child()->deterministic(); }
bool Bin::foldable() const { return deterministic() && child()->foldable(); }
bool Bin::throwable() const { return !binding_matches_input() || function()->throwable() || child()->throwable(); }
bool Bin::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const Bin &>(expression);
    return bool(function())==bool(other.function()) && (!function() || function()->equals(*other.function()));
}
size_t Bin::parameter_hash() const { return function()?function()->hash_code():0; }
bool Hex::binding_matches_input() const {
    return function() && function()->kind()==BinHexKind::Hex && child()->resolved() &&
        function()->input_types()==std::vector<AnnotatedType>{{child()->data_type(),child()->type_annotations()}};
}
execution::PlanningBorrow<const Hex> Hex::with_native_definition(Definition definition) const {
    auto access = execution::CurrentAccess::get();
    auto result=CurrentOrigin::with_origin(origin(),[&] { return NodeFactory<Hex>::make(access, child(),std::move(definition)); });
    result->copy_tags_from(*this); return result;
}
ExpectsInputTypes::InputTypes Hex::input_types() const {
    return {NativeInputType::one_of({NativeInputType::numeric(),NativeInputType::string(),
        NativeInputType::exact(duckdb::LogicalType::BLOB),NativeInputType::exact(duckdb::LogicalType::BIGNUM)})};
}
TypeCheckResult Hex::check_input_data_types() const {
    const auto result=Base::check_input_data_types(); if (result.is_failure()) return result;
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure,"NATIVE_HEX_NOT_BOUND",{}};
    return {};
}
duckdb::LogicalType Hex::data_type() const {
    if (!binding_matches_input()) throw std::logic_error("NATIVE_HEX_NOT_BOUND");
    return function()->result_type().native_type;
}
TypeAnnotationsPtr Hex::type_annotations() const { return binding_matches_input()?function()->result_type().annotations:nullptr; }
bool Hex::nullable() const { return !binding_matches_input() || function()->result_nullable() || child()->nullable(); }
bool Hex::null_intolerant() const { return binding_matches_input() && function()->null_intolerant(); }
bool Hex::deterministic() const { return binding_matches_input() && function()->deterministic() && child()->deterministic(); }
bool Hex::foldable() const { return deterministic() && child()->foldable(); }
bool Hex::throwable() const { return !binding_matches_input() || function()->throwable() || child()->throwable(); }
bool Hex::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const Hex &>(expression);
    return bool(function())==bool(other.function()) && (!function() || function()->equals(*other.function()));
}
size_t Hex::parameter_hash() const { return function()?function()->hash_code():0; }
bool RoundBase::binding_matches_input() const {
    return function() && children_resolved() && scale()->foldable() && function()->kind()==kind() && function()->ansi_enabled()==ansi_enabled() &&
        function()->input_types()==std::vector<AnnotatedType>{{child()->data_type(),child()->type_annotations()},{scale()->data_type(),scale()->type_annotations()}} && function()->accepts_scale(*scale());
}
execution::PlanningBorrow<const RoundBase> RoundBase::with_native_definition(Definition definition) const {
    auto result=CurrentOrigin::with_origin(origin(),[&] { return rebuild(child(),scale(),std::move(definition)); });
    result->copy_tags_from(*this);return result;
}
TypeCheckResult RoundBase::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if (result.is_failure()) return result;
    if (!scale()->foldable()) return {TypeCheckResult::Kind::DataTypeMismatch,"NON_FOLDABLE_INPUT",{{"inputName","scale"},{"inputType",scale()->data_type().ToString()},{"inputExpr",scale()->sql()}}};
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure,"NATIVE_ROUND_NOT_BOUND",{}};
    return {};
}
duckdb::LogicalType RoundBase::data_type() const {
    if (!binding_matches_input()) throw std::logic_error("NATIVE_ROUND_NOT_BOUND");
    return function()->result_type().native_type;
}
TypeAnnotationsPtr RoundBase::type_annotations() const { return binding_matches_input()?function()->result_type().annotations:nullptr; }
bool RoundBase::deterministic() const { return binding_matches_input() && function()->deterministic() && child()->deterministic() && scale()->deterministic(); }
bool RoundBase::throwable() const { return !binding_matches_input() || function()->throwable() || child()->throwable() || scale()->throwable(); }
bool RoundBase::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const RoundBase &>(expression);
    return ansi_enabled()==other.ansi_enabled() && bool(function())==bool(other.function()) && (!function() || function()->equals(*other.function()));
}
size_t RoundBase::parameter_hash() const { return (function()?function()->hash_code():0) ^ static_cast<size_t>(ansi_enabled()); }
} // namespace cspark::catalyst
