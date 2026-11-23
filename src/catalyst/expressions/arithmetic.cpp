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
#include "cspark/catalyst/expressions/arithmetic.hpp"
namespace cspark::catalyst {
bool UnaryArithmeticExpression::binding_matches_input() const {
    return function_ && child()->resolved() && function_->kind() == kind() && function_->fail_on_error() == fail_on_error_ &&
        function_->input_types() == std::vector<AnnotatedType>{{child()->data_type(), child()->type_annotations()}};
}
std::shared_ptr<const UnaryArithmeticExpression> UnaryArithmeticExpression::with_native_definition(Definition function) const {
    auto result = rebuild(child(), std::move(function)); result->copy_tags_from(*this); return result;
}
TypeCheckResult UnaryArithmeticExpression::check_input_data_types() const {
    const auto check = Base::check_input_data_types();
    if (check.is_failure()) return check;
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "NATIVE_UNARY_ARITHMETIC_NOT_BOUND", {}};
    return {};
}
duckdb::LogicalType UnaryArithmeticExpression::data_type() const { return binding_matches_input() ? function_->result_type().native_type : child()->data_type(); }
TypeAnnotationsPtr UnaryArithmeticExpression::type_annotations() const { return binding_matches_input() ? function_->result_type().annotations : child()->type_annotations(); }
bool UnaryArithmeticExpression::nullable() const { return !binding_matches_input() || function_->result_nullable() || child()->nullable(); }
bool UnaryArithmeticExpression::deterministic() const { return binding_matches_input() && function_->deterministic() && child()->deterministic(); }
bool UnaryArithmeticExpression::foldable() const { return deterministic() && child()->foldable(); }
bool UnaryArithmeticExpression::throwable() const { return !binding_matches_input() || function_->throwable() || child()->throwable(); }
bool UnaryArithmeticExpression::null_intolerant() const { return binding_matches_input() && function_->null_intolerant(); }
bool UnaryArithmeticExpression::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const UnaryArithmeticExpression &>(expression);
    return fail_on_error_ == other.fail_on_error_ && bool(function_) == bool(other.function_) && (!function_ || function_->equals(*other.function_));
}
size_t UnaryArithmeticExpression::parameter_hash() const { return (function_ ? function_->hash_code() : 0) ^ std::hash<bool>{}(fail_on_error_); }
std::string UnaryArithmeticExpression::code_arguments() const { return child()->as_code() + (fail_on_error_ ? ",true" : ",false"); }
AnyTreeNode::JsonFields UnaryArithmeticExpression::json_fields() const { return {{"child",child()->to_json()},{"failOnError",fail_on_error_ ? "true" : "false"},{"nativeBound",binding_matches_input() ? "true" : "false"}}; }
std::string UnaryMinus::sql() const {
    const auto alias = get_tag_value(FUNC_ALIAS).value_or("-");
    return alias == "-" ? "(- " + child()->sql() + ')' : alias + '(' + child()->sql() + ')';
}
bool BinaryArithmetic::binding_matches_input() const {
    return function_ && children_resolved() && function_->kind() == kind() && function_->eval_mode() == eval_mode_ &&
        function_->input_types() == std::vector<AnnotatedType>{{left()->data_type(), left()->type_annotations()}, {right()->data_type(), right()->type_annotations()}} && function_->accepts_inputs(children());
}
std::shared_ptr<const BinaryArithmetic> BinaryArithmetic::with_native_definition(Definition definition) const {
    auto result = rebuild(left(), right(), std::move(definition)); result->copy_tags_from(*this); return result;
}
TypeCheckResult BinaryArithmetic::check_input_data_types() const {
    const auto l = left()->data_type(), r = right()->data_type();
    if (l.id() == duckdb::LogicalTypeId::DECIMAL && r.id() == duckdb::LogicalTypeId::DECIMAL && input_type().accepts_type(l) && input_type().accepts_type(r)) {
        // Native binding supplies the result domain; do not copy Spark's
        // precision/scale formula into a second arithmetic type system.
    } else {
        const auto check = BinaryOperator::check_input_data_types(); if (check.is_failure()) return check;
    }
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "NATIVE_BINARY_ARITHMETIC_NOT_BOUND", {}};
    return {};
}
duckdb::LogicalType BinaryArithmetic::data_type() const {
    if (binding_matches_input()) return function_->result_type().native_type;
    // Source BinaryArithmetic.internalDataType is lazy and reads both inputs
    // before returning the left domain. This is an analysis fact only:
    // check_input_data_types/resolved still require a native definition.
    std::call_once(analysis_type_once_, [&] {
        const auto left_type = left()->data_type();
        const auto right_type = right()->data_type();
        if (left_type.id() == duckdb::LogicalTypeId::DECIMAL && right_type.id() == duckdb::LogicalTypeId::DECIMAL)
            throw std::invalid_argument("native binary arithmetic decimal result type requires binding");
        analysis_type_ = left_type;
    });
    return *analysis_type_;
}
TypeAnnotationsPtr BinaryArithmetic::type_annotations() const { return binding_matches_input() ? function_->result_type().annotations : nullptr; }
bool BinaryArithmetic::nullable() const { return !binding_matches_input() || function_->result_nullable() || left()->nullable() || right()->nullable(); }
bool BinaryArithmetic::deterministic() const { return binding_matches_input() && function_->deterministic() && Expression::deterministic(); }
bool BinaryArithmetic::foldable() const { return deterministic() && left()->foldable() && right()->foldable(); }
bool BinaryArithmetic::throwable() const { return !binding_matches_input() || function_->throwable() || Expression::throwable(); }
bool BinaryArithmetic::null_intolerant() const { return binding_matches_input() && function_->null_intolerant(); }
bool BinaryArithmetic::can_commute() const {
    return binding_matches_input() && function_->can_commute() && deterministic() && !left()->throwable() && !right()->throwable();
}
bool BinaryArithmetic::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const BinaryArithmetic &>(expression);
    return eval_mode_ == other.eval_mode_ && bool(function_) == bool(other.function_) && (!function_ || function_->equals(*other.function_));
}
size_t BinaryArithmetic::parameter_hash() const { return (function_ ? function_->hash_code() : 0) ^ static_cast<size_t>(eval_mode_); }
std::string BinaryArithmetic::code_arguments() const { return left()->as_code() + ',' + right()->as_code() + ',' + std::to_string(static_cast<int>(eval_mode_)); }
AnyTreeNode::JsonFields BinaryArithmetic::json_fields() const { return {{"left",left()->to_json()},{"right",right()->to_json()},{"evalMode",quote_json(eval_mode_ == EvalMode::Ansi ? "ANSI" : eval_mode_ == EvalMode::Try ? "TRY" : "LEGACY")}}; }
Expression::Ptr Add::compute_canonicalized() const {
    if (!can_commute()) return Expression::compute_canonicalized();
    auto result = build_canonicalized_plan(*this, [&](const Expression &expression) -> std::optional<Children> {
        const auto *node = dynamic_cast<const Add *>(&expression);
        if (!node || node->eval_mode() != eval_mode() || !node->can_commute()) return {};
        if (node != this && !function()->can_reassociate()) return {};
        return node->children();
    }, [&](Ptr l, Ptr r) { return rebuild(std::move(l), std::move(r), function()); }, commutative_options(), eval_mode());
    // Source Add's SPARK-40903 output-type check remains mandatory.
    return resolved() && result->resolved() && result->data_type().EqualsIncludingCollation(data_type()) ? result : Expression::compute_canonicalized();
}
Expression::Ptr Multiply::compute_canonicalized() const {
    if (!can_commute()) return Expression::compute_canonicalized();
    return build_canonicalized_plan(*this, [&](const Expression &expression) -> std::optional<Children> {
        const auto *node = dynamic_cast<const Multiply *>(&expression);
        if (!node || node->eval_mode() != eval_mode() || !node->can_commute()) return {};
        if (node != this && !function()->can_reassociate()) return {};
        return node->children();
    }, [&](Ptr l, Ptr r) { return rebuild(std::move(l), std::move(r), function()); }, commutative_options(), eval_mode());
}
} // namespace cspark::catalyst
