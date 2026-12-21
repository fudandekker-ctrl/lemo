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
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
namespace lemo::catalyst {
TryArithmeticExpression::PreparedBase TryArithmeticExpression::prepare_base(PlanningOwnerAccess &access,
        BinaryArithmeticKind kind,Ptr left,Ptr right,Ptr replacement) {
    if(!left || !right)throw std::invalid_argument("TRY arithmetic wrapper requires two parameters");
    auto origin=capture_origin();
    if(!replacement) {
        const bool numeric=left->data_type().IsNumeric() && right->data_type().IsNumeric();
        const auto mode=numeric?EvalMode::Try:EvalMode::Ansi;
        switch(kind) {
        case BinaryArithmeticKind::Add: replacement=NodeFactory<Add>::make(access,left,right,mode);break;
        case BinaryArithmeticKind::Subtract: replacement=NodeFactory<Subtract>::make(access,left,right,mode);break;
        case BinaryArithmeticKind::Multiply: replacement=NodeFactory<Multiply>::make(access,left,right,mode);break;
        default: throw std::logic_error("unsupported TRY arithmetic wrapper kind");
        }
        // The fixed source catches the complete ANSI expression for date or
        // interval inputs. Its actual lowering remains subject to the normal
        // native type/binding qualification; this is not a second evaluator.
        if(!numeric)replacement=NodeFactory<TryEval>::make(access,std::move(replacement));
    }
    Fields fields(std::make_tuple(access.member(left),access.member(right)));
    auto children=UnaryLike<RuntimeReplaceable>::prepare_children(access,Children{std::move(replacement)});
    return {std::move(origin),std::move(children),std::move(fields)};
}
bool UnaryArithmeticExpression::binding_matches_input() const {
    return function() && child()->resolved() && function()->kind() == kind() && function()->fail_on_error() == fail_on_error() &&
        function()->input_types() == std::vector<AnnotatedType>{{child()->data_type(), child()->type_annotations()}};
}
PlanningBorrow<const UnaryArithmeticExpression> UnaryArithmeticExpression::with_native_definition(Definition function) const {
    auto result = rebuild(child(), std::move(function)); result->copy_tags_from(*this); return result;
}
TypeCheckResult UnaryArithmeticExpression::check_input_data_types() const {
    const auto check = Base::check_input_data_types();
    if (check.is_failure()) return check;
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "NATIVE_UNARY_ARITHMETIC_NOT_BOUND", {}};
    return {};
}
duckdb::LogicalType UnaryArithmeticExpression::data_type() const { return binding_matches_input() ? function()->result_type().native_type : child()->data_type(); }
TypeAnnotationsPtr UnaryArithmeticExpression::type_annotations() const { return binding_matches_input() ? function()->result_type().annotations : child()->type_annotations(); }
bool UnaryArithmeticExpression::nullable() const { return !binding_matches_input() || function()->result_nullable() || child()->nullable(); }
bool UnaryArithmeticExpression::deterministic() const { return binding_matches_input() && function()->deterministic() && child()->deterministic(); }
bool UnaryArithmeticExpression::foldable() const { return deterministic() && child()->foldable(); }
bool UnaryArithmeticExpression::throwable() const { return !binding_matches_input() || function()->throwable() || child()->throwable(); }
bool UnaryArithmeticExpression::null_intolerant() const { return binding_matches_input() && function()->null_intolerant(); }
bool UnaryArithmeticExpression::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const UnaryArithmeticExpression &>(expression);
    return fail_on_error() == other.fail_on_error() && bool(function()) == bool(other.function()) && (!function() || function()->equals(*other.function()));
}
size_t UnaryArithmeticExpression::parameter_hash() const { return (function() ? function()->hash_code() : 0) ^ std::hash<bool>{}(fail_on_error()); }
std::string UnaryArithmeticExpression::code_arguments() const { return child()->as_code() + (fail_on_error() ? ",true" : ",false"); }
AnyTreeNode::JsonFields UnaryArithmeticExpression::json_fields() const { return {{"child",child()->to_json()},{"failOnError",fail_on_error() ? "true" : "false"},{"nativeBound",binding_matches_input() ? "true" : "false"}}; }
std::string UnaryMinus::sql() const {
    const auto alias = get_tag_value(FUNC_ALIAS).value_or("-");
    return alias == "-" ? "(- " + child()->sql() + ')' : alias + '(' + child()->sql() + ')';
}
bool BinaryArithmetic::binding_matches_input() const {
    const auto scope = BinaryBindingCheckScope::current();
    if (scope && binding_verified_in_ == scope) return true;
    const bool matches = function() && children_resolved() && function()->kind() == kind() && function()->eval_mode() == eval_mode() &&
        function()->input_types() == std::vector<AnnotatedType>{{left()->data_type(), left()->type_annotations()}, {right()->data_type(), right()->type_annotations()}} && function()->accepts_inputs(Children(children().begin(), children().end()));
    if (matches && scope) binding_verified_in_ = scope;
    return matches;
}
PlanningBorrow<const BinaryArithmetic> BinaryArithmetic::with_native_definition(Definition definition) const {
    auto result = rebuild(left(), right(), std::move(definition)); result->copy_tags_from(*this); return result;
}
TypeCheckResult BinaryArithmetic::check_input_data_types() const {
    const auto l = left()->data_type(), r = right()->data_type();
    const auto expected = input_type();
    const bool accepted_numeric = l.IsNumeric() && r.IsNumeric() &&
        expected.accepts_type(l) && expected.accepts_type(r);
    // A native numeric overload supplies each operand type independently.
    // A rewrite still has to match its exact definition and literal context.
    if (accepted_numeric && binding_matches_input()) return {};
    if (!(accepted_numeric && l.id() == duckdb::LogicalTypeId::DECIMAL &&
            r.id() == duckdb::LogicalTypeId::DECIMAL)) {
        const auto check = BinaryOperator::check_input_data_types(); if (check.is_failure()) return check;
    }
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "NATIVE_BINARY_ARITHMETIC_NOT_BOUND", {}};
    return {};
}
duckdb::LogicalType BinaryArithmetic::data_type() const {
    if (binding_matches_input()) return function()->result_type().native_type;
    // Source BinaryArithmetic.internalDataType is lazy and reads both inputs
    // before returning the left domain. This is an analysis fact only:
    // check_input_data_types/resolved still require a native definition.
    std::call_once(analysis_type_once_, [&] {
        const auto left_type = left()->data_type();
        const auto right_type = right()->data_type();
        if (left_type.id() == duckdb::LogicalTypeId::DECIMAL && right_type.id() == duckdb::LogicalTypeId::DECIMAL)
            throw std::invalid_argument("native binary arithmetic decimal result type requires binding");
        fields_.get<3>().emplace(qualify_native(left_type));
    });
    return fields_.get<3>()->get();
}
TypeAnnotationsPtr BinaryArithmetic::type_annotations() const { return binding_matches_input() ? function()->result_type().annotations : nullptr; }
bool BinaryArithmetic::nullable() const { return !binding_matches_input() || function()->result_nullable() || left()->nullable() || right()->nullable(); }
bool BinaryArithmetic::deterministic() const { return binding_matches_input() && function()->deterministic() && Expression::deterministic(); }
bool BinaryArithmetic::foldable() const { return deterministic() && left()->foldable() && right()->foldable(); }
bool BinaryArithmetic::throwable() const { return !binding_matches_input() || function()->throwable() || Expression::throwable(); }
bool BinaryArithmetic::null_intolerant() const { return binding_matches_input() && function()->null_intolerant(); }
bool BinaryArithmetic::can_commute() const {
    return binding_matches_input() && function()->can_commute() && deterministic() && !left()->throwable() && !right()->throwable();
}
bool BinaryArithmetic::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const BinaryArithmetic &>(expression);
    return eval_mode() == other.eval_mode() && bool(function()) == bool(other.function()) && (!function() || function()->equals(*other.function()));
}
size_t BinaryArithmetic::parameter_hash() const { return (function() ? function()->hash_code() : 0) ^ static_cast<size_t>(eval_mode()); }
std::string BinaryArithmetic::code_arguments() const { return left()->as_code() + ',' + right()->as_code() + ',' + std::to_string(static_cast<int>(eval_mode())); }
AnyTreeNode::JsonFields BinaryArithmetic::json_fields() const { return {{"left",left()->to_json()},{"right",right()->to_json()},{"evalMode",quote_json(eval_mode() == EvalMode::Ansi ? "ANSI" : eval_mode() == EvalMode::Try ? "TRY" : "LEGACY")}}; }
Expression::Ptr Add::compute_canonicalized() const {
    if (!can_commute()) return Expression::compute_canonicalized();
    auto result = build_canonicalized_plan(*this, [&](const Expression &expression) -> std::optional<Children> {
        const auto *node = dynamic_cast<const Add *>(&expression);
        if (!node || node->eval_mode() != eval_mode() || !node->can_commute()) return {};
        if (node != this && !function()->can_reassociate()) return {};
        return Children(node->children().begin(), node->children().end());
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
        return Children(node->children().begin(), node->children().end());
    }, [&](Ptr l, Ptr r) { return rebuild(std::move(l), std::move(r), function()); }, commutative_options(), eval_mode());
}
bool is_bound_bigint_column_offset(const Expression &expression) {
    const auto *value = dynamic_cast<const BinaryArithmetic *>(&expression);
    if ((!dynamic_cast<const Add *>(&expression) && !dynamic_cast<const Subtract *>(&expression)) ||
            !value || value->eval_mode() != EvalMode::Ansi || !value->binding_matches_input()) return false;
    const auto *attribute = dynamic_cast<const AttributeReference *>(&*value->left());
    const auto *literal = dynamic_cast<const Literal *>(&*value->right());
    return attribute && literal && !literal->value().IsNull() && value->deterministic() &&
        value->data_type() == duckdb::LogicalType::BIGINT && !value->type_annotations() &&
        attribute->data_type() == duckdb::LogicalType::BIGINT && !attribute->type_annotations() &&
        literal->data_type() == duckdb::LogicalType::BIGINT && !literal->type_annotations();
}
} // namespace lemo::catalyst
