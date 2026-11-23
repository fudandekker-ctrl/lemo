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
#include "cspark/catalyst/expressions/string_expressions.hpp"
namespace cspark::catalyst {
bool CaseConversionExpression::binding_matches_input() const {
    if(!function_ || !child()->resolved() || function_->kind()!=kind())return false;
    const auto inputs=function_->input_types();
    return inputs.size()==1 && inputs[0]==AnnotatedType{child()->data_type(),child()->type_annotations()};
}
duckdb::LogicalType CaseConversionExpression::data_type() const { return function_?function_->result_type().native_type:child()->data_type(); }
TypeAnnotationsPtr CaseConversionExpression::type_annotations() const { return function_?function_->result_type().annotations:child()->type_annotations(); }
bool CaseConversionExpression::nullable() const { return !binding_matches_input() || !function_->preserves_non_null() || child()->nullable(); }
bool CaseConversionExpression::null_intolerant() const { return binding_matches_input() && function_->null_intolerant(); }
bool CaseConversionExpression::deterministic() const { return binding_matches_input() && function_->deterministic() && child()->deterministic(); }
bool CaseConversionExpression::foldable() const { return deterministic() && child()->foldable(); }
bool CaseConversionExpression::throwable() const { return !binding_matches_input() || function_->throwable() || child()->throwable(); }
TypeCheckResult CaseConversionExpression::check_input_data_types() const {
    const auto check=String2StringExpression<UnaryExpression>::check_input_data_types();
    if(check.is_failure())return check;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"Case conversion requires native binding for its current input",{}};
    return {};
}
bool CaseConversionExpression::same_parameters(const Expression &other) const {
    const auto &node=static_cast<const CaseConversionExpression &>(other);
    return bool(function_)==bool(node.function_) && (!function_ || function_->equals(*node.function_));
}
bool StringPredicate::binding_matches_input() const {
    return function_ && children_resolved() && function_->kind()==kind() &&
        function_->result_type().native_type.EqualsIncludingCollation(duckdb::LogicalType::BOOLEAN) &&
        function_->input_types()==std::vector<AnnotatedType>{{left()->data_type(),left()->type_annotations()},{right()->data_type(),right()->type_annotations()}};
}
std::shared_ptr<const StringPredicate> StringPredicate::with_native_definition(Definition function) const {
    auto result=CurrentOrigin::with_origin(origin(),[&]{return rebuild(left(),right(),std::move(function));});result->copy_tags_from(*this);return result;
}
TypeCheckResult StringPredicate::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_PREDICATE_NOT_BOUND",{}};
    return {};
}
bool StringPredicate::nullable() const { return !binding_matches_input() || function_->result_nullable() || left()->nullable() || right()->nullable(); }
bool StringPredicate::null_intolerant() const { return binding_matches_input() && function_->null_intolerant(); }
bool StringPredicate::deterministic() const { return binding_matches_input() && function_->deterministic() && left()->deterministic() && right()->deterministic(); }
bool StringPredicate::foldable() const { return deterministic() && left()->foldable() && right()->foldable(); }
bool StringPredicate::throwable() const { return !binding_matches_input() || function_->throwable() || left()->throwable() || right()->throwable(); }
bool StringPredicate::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const StringPredicate &>(expression);
    return bool(function_)==bool(other.function_) && (!function_ || function_->equals(*other.function_));
}
size_t StringPredicate::parameter_hash() const { return function_?function_->hash_code():0; }
bool Length::binding_matches_input() const {
    return function_ && function_->kind()==kind() && child()->resolved() &&
        function_->input_types()==std::vector<AnnotatedType>{{child()->data_type(),child()->type_annotations()}};
}
std::shared_ptr<const Length> Length::with_native_definition(Definition function) const {
    auto result=CurrentOrigin::with_origin(origin(),[&]{return std::make_shared<Length>(child(),std::move(function));});
    result->copy_tags_from(*this);return result;
}
Length::InputTypes Length::input_types() const { return {NativeInputType::one_of({NativeInputType::string(),NativeInputType::exact(duckdb::LogicalType::BLOB)})}; }
TypeCheckResult Length::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_UNARY_NOT_BOUND",{}};
    return {};
}
duckdb::LogicalType Length::data_type() const {
    if(!binding_matches_input())throw std::logic_error("NATIVE_STRING_UNARY_NOT_BOUND");
    return function_->result_type().native_type;
}
TypeAnnotationsPtr Length::type_annotations() const { return binding_matches_input()?function_->result_type().annotations:nullptr; }
bool Length::nullable() const { return !binding_matches_input() || function_->result_nullable() || child()->nullable(); }
bool Length::null_intolerant() const { return binding_matches_input() && function_->null_intolerant(); }
bool Length::deterministic() const { return binding_matches_input() && function_->deterministic() && child()->deterministic(); }
bool Length::foldable() const { return deterministic() && child()->foldable(); }
bool Length::throwable() const { return !binding_matches_input() || function_->throwable() || child()->throwable(); }
bool Length::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const Length&>(expression);
    return bool(function_)==bool(other.function_) && (!function_ || function_->equals(*other.function_));
}
bool BitLength::binding_matches_input() const {
    return function_ && function_->kind()==kind() && child()->resolved() &&
        function_->input_types()==std::vector<AnnotatedType>{{child()->data_type(),child()->type_annotations()}};
}
std::shared_ptr<const BitLength> BitLength::with_native_definition(Definition function) const {
    auto result=CurrentOrigin::with_origin(origin(),[&]{return std::make_shared<BitLength>(child(),std::move(function));});
    result->copy_tags_from(*this);return result;
}
BitLength::InputTypes BitLength::input_types() const { return {NativeInputType::one_of({NativeInputType::string(),NativeInputType::exact(duckdb::LogicalType::BLOB)})}; }
TypeCheckResult BitLength::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_UNARY_NOT_BOUND",{}};
    return {};
}
duckdb::LogicalType BitLength::data_type() const {
    if(!binding_matches_input())throw std::logic_error("NATIVE_STRING_UNARY_NOT_BOUND");
    return function_->result_type().native_type;
}
TypeAnnotationsPtr BitLength::type_annotations() const { return binding_matches_input()?function_->result_type().annotations:nullptr; }
bool BitLength::nullable() const { return !binding_matches_input() || function_->result_nullable() || child()->nullable(); }
bool BitLength::null_intolerant() const { return binding_matches_input() && function_->null_intolerant(); }
bool BitLength::deterministic() const { return binding_matches_input() && function_->deterministic() && child()->deterministic(); }
bool BitLength::foldable() const { return deterministic() && child()->foldable(); }
bool BitLength::throwable() const { return !binding_matches_input() || function_->throwable() || child()->throwable(); }
bool BitLength::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const BitLength&>(expression);
    return bool(function_)==bool(other.function_) && (!function_ || function_->equals(*other.function_));
}
bool OctetLength::binding_matches_input() const {
    return function_ && function_->kind()==kind() && child()->resolved() &&
        function_->input_types()==std::vector<AnnotatedType>{{child()->data_type(),child()->type_annotations()}};
}
std::shared_ptr<const OctetLength> OctetLength::with_native_definition(Definition function) const {
    auto result=CurrentOrigin::with_origin(origin(),[&]{return std::make_shared<OctetLength>(child(),std::move(function));});
    result->copy_tags_from(*this);return result;
}
OctetLength::InputTypes OctetLength::input_types() const { return {NativeInputType::one_of({NativeInputType::string(),NativeInputType::exact(duckdb::LogicalType::BLOB)})}; }
TypeCheckResult OctetLength::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_UNARY_NOT_BOUND",{}};
    return {};
}
duckdb::LogicalType OctetLength::data_type() const {
    if(!binding_matches_input())throw std::logic_error("NATIVE_STRING_UNARY_NOT_BOUND");
    return function_->result_type().native_type;
}
TypeAnnotationsPtr OctetLength::type_annotations() const { return binding_matches_input()?function_->result_type().annotations:nullptr; }
bool OctetLength::nullable() const { return !binding_matches_input() || function_->result_nullable() || child()->nullable(); }
bool OctetLength::null_intolerant() const { return binding_matches_input() && function_->null_intolerant(); }
bool OctetLength::deterministic() const { return binding_matches_input() && function_->deterministic() && child()->deterministic(); }
bool OctetLength::foldable() const { return deterministic() && child()->foldable(); }
bool OctetLength::throwable() const { return !binding_matches_input() || function_->throwable() || child()->throwable(); }
bool OctetLength::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const OctetLength&>(expression);
    return bool(function_)==bool(other.function_) && (!function_ || function_->equals(*other.function_));
}
bool Ascii::binding_matches_input() const {
    return function_ && function_->kind()==kind() && child()->resolved() &&
        function_->input_types()==std::vector<AnnotatedType>{{child()->data_type(),child()->type_annotations()}};
}
std::shared_ptr<const Ascii> Ascii::with_native_definition(Definition function) const {
    auto result=CurrentOrigin::with_origin(origin(),[&]{return std::make_shared<Ascii>(child(),std::move(function));});
    result->copy_tags_from(*this);return result;
}
Ascii::InputTypes Ascii::input_types() const { return {NativeInputType::string()}; }
TypeCheckResult Ascii::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_UNARY_NOT_BOUND",{}};
    return {};
}
duckdb::LogicalType Ascii::data_type() const {
    if(!binding_matches_input())throw std::logic_error("NATIVE_STRING_UNARY_NOT_BOUND");
    return function_->result_type().native_type;
}
TypeAnnotationsPtr Ascii::type_annotations() const { return binding_matches_input()?function_->result_type().annotations:nullptr; }
bool Ascii::nullable() const { return !binding_matches_input() || function_->result_nullable() || child()->nullable(); }
bool Ascii::null_intolerant() const { return binding_matches_input() && function_->null_intolerant(); }
bool Ascii::deterministic() const { return binding_matches_input() && function_->deterministic() && child()->deterministic(); }
bool Ascii::foldable() const { return deterministic() && child()->foldable(); }
bool Ascii::throwable() const { return !binding_matches_input() || function_->throwable() || child()->throwable(); }
bool Ascii::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const Ascii&>(expression);
    return bool(function_)==bool(other.function_) && (!function_ || function_->equals(*other.function_));
}
bool Chr::binding_matches_input() const {
    return function_ && function_->kind()==kind() && child()->resolved() &&
        function_->input_types()==std::vector<AnnotatedType>{{child()->data_type(),child()->type_annotations()}};
}
std::shared_ptr<const Chr> Chr::with_native_definition(Definition function) const {
    auto result=CurrentOrigin::with_origin(origin(),[&]{return std::make_shared<Chr>(child(),std::move(function));});
    result->copy_tags_from(*this);return result;
}
Chr::InputTypes Chr::input_types() const { return {NativeInputType::integral()}; }
TypeCheckResult Chr::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_UNARY_NOT_BOUND",{}};
    return {};
}
duckdb::LogicalType Chr::data_type() const {
    if(!binding_matches_input())throw std::logic_error("NATIVE_STRING_UNARY_NOT_BOUND");
    return function_->result_type().native_type;
}
TypeAnnotationsPtr Chr::type_annotations() const { return binding_matches_input()?function_->result_type().annotations:nullptr; }
bool Chr::nullable() const { return !binding_matches_input() || function_->result_nullable() || child()->nullable(); }
bool Chr::null_intolerant() const { return binding_matches_input() && function_->null_intolerant(); }
bool Chr::deterministic() const { return binding_matches_input() && function_->deterministic() && child()->deterministic(); }
bool Chr::foldable() const { return deterministic() && child()->foldable(); }
bool Chr::throwable() const { return !binding_matches_input() || function_->throwable() || child()->throwable(); }
bool Chr::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const Chr&>(expression);
    return bool(function_)==bool(other.function_) && (!function_ || function_->equals(*other.function_));
}
} // namespace cspark::catalyst
