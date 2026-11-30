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
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include <limits>
namespace lemo::catalyst {
Base64::GCArgs Base64::prepare(PlanningOwnerAccess &access, Ptr child, std::optional<bool> chunk) {
    const bool selected=chunk?*chunk:sql::internal::SQLConf::get()->chunk_base64_string_enabled();
    auto origin=capture_origin();
    const auto replacement=NodeFactory<Base64Encode>::make(access,child,selected);
    auto children=UnaryLike<RuntimeReplaceable>::prepare_children(access,Children{std::move(child)});
    return {std::move(origin),std::move(children),Fields(std::make_tuple(access.member(replacement)))};
}
bool Substring::binding_matches_input() const {
    if(!function() || !children_resolved())return false;
    std::vector<AnnotatedType> types;
    for(const auto &child:children())types.emplace_back(child->data_type(),child->type_annotations());
    return function()->input_types()==types && function()->result_type()==AnnotatedType{data_type(),type_annotations()};
}
Substring::InputTypes Substring::input_types() const {
    if(function()) {
        InputTypes result;for(const auto &type:function()->input_types())result.push_back(NativeInputType::exact(type.native_type));return result;
    }
    return {NativeInputType::one_of({NativeInputType::string(),NativeInputType::exact(duckdb::LogicalType::BLOB)}),
        NativeInputType::exact(duckdb::LogicalType::INTEGER),NativeInputType::exact(duckdb::LogicalType::INTEGER)};
}
TypeCheckResult Substring::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_SUBSTRING_NOT_BOUND",{}};
    return {};
}
bool StringRepeat::binding_matches_input() const {
    if(!function() || !children_resolved())return false;
    std::vector<AnnotatedType> types;
    for(const auto &child:children())types.emplace_back(child->data_type(),child->type_annotations());
    return function()->input_types()==types && function()->result_type()==AnnotatedType{data_type(),type_annotations()};
}
StringRepeat::InputTypes StringRepeat::input_types() const {
    if(function()) {
        InputTypes result;for(const auto &type:function()->input_types())result.push_back(NativeInputType::exact(type.native_type));return result;
    }
    return {NativeInputType::string(),NativeInputType::exact(duckdb::LogicalType::INTEGER)};
}
TypeCheckResult StringRepeat::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_REPEAT_NOT_BOUND",{}};
    return {};
}
bool StringInstr::binding_matches_input() const {
    if(!function() || !children_resolved())return false;
    std::vector<AnnotatedType> types;
    for(const auto &child:children())types.emplace_back(child->data_type(),child->type_annotations());
    return function()->input_types()==types && function()->result_type()==AnnotatedType{data_type(),type_annotations()};
}
StringInstr::InputTypes StringInstr::input_types() const {
    if(function()) {
        InputTypes result;for(const auto &type:function()->input_types())result.push_back(NativeInputType::exact(type.native_type));return result;
    }
    return {NativeInputType::string(),NativeInputType::string()};
}
TypeCheckResult StringInstr::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_INSTR_NOT_BOUND",{}};
    return {};
}
StringReplace::GCArgs StringReplace::prepare(PlanningOwnerAccess &access, Ptr src, Ptr search) {
    return prepare(access,std::move(src),std::move(search),NodeFactory<Literal>::make(access,duckdb::Value("")));
}
bool StringReplace::binding_matches_input() const {
    if(!function() || !children_resolved())return false;
    std::vector<AnnotatedType> types;
    for(const auto &child:children())types.emplace_back(child->data_type(),child->type_annotations());
    return function()->input_types()==types && function()->result_type()==AnnotatedType{data_type(),type_annotations()};
}
StringReplace::InputTypes StringReplace::input_types() const {
    if(function()) {
        InputTypes result;for(const auto &type:function()->input_types())result.push_back(NativeInputType::exact(type.native_type));return result;
    }
    return {NativeInputType::string(),NativeInputType::string(),NativeInputType::string()};
}
TypeCheckResult StringReplace::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_REPLACE_NOT_BOUND",{}};
    return {};
}
StringTrim::GCArgs StringTrim::prepare(PlanningOwnerAccess &access, Children children,
        PlanningBorrow<const NativeScalarFunction> function) {
    if(children.size()!=1 && children.size()!=2)throw std::invalid_argument("StringTrim requires one or two children");
    auto origin=capture_origin();std::vector<cppgc::Member<const Expression>> stored;
    for(const auto &child:children) {
        if(!child)throw std::invalid_argument("null StringTrim child");
        stored.push_back(access.member(child));
    }
    return {std::move(origin),Fields(std::make_tuple(std::move(stored),access.member(function)))};
}
bool StringTrim::binding_matches_input() const {
    if(!function() || !children_resolved())return false;
    std::vector<AnnotatedType> types;
    for(const auto &child:children())types.emplace_back(child->data_type(),child->type_annotations());
    return function()->input_types()==types && function()->result_type()==AnnotatedType{data_type(),type_annotations()};
}
StringTrim::InputTypes StringTrim::input_types() const {
    if(function()) {
        InputTypes result;for(const auto &type:function()->input_types())result.push_back(NativeInputType::exact(type.native_type));return result;
    }
    return InputTypes(children().size(),NativeInputType::string());
}
TypeCheckResult StringTrim::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_TRIM_NOT_BOUND",{}};
    return {};
}
StringTrimLeft::GCArgs StringTrimLeft::prepare(PlanningOwnerAccess &access, Children children,
        PlanningBorrow<const NativeScalarFunction> function) {
    if(children.size()!=1 && children.size()!=2)throw std::invalid_argument("StringTrimLeft requires one or two children");
    auto origin=capture_origin();std::vector<cppgc::Member<const Expression>> stored;
    for(const auto &child:children) {
        if(!child)throw std::invalid_argument("null StringTrimLeft child");
        stored.push_back(access.member(child));
    }
    return {std::move(origin),Fields(std::make_tuple(std::move(stored),access.member(function)))};
}
bool StringTrimLeft::binding_matches_input() const {
    if(!function() || !children_resolved())return false;
    std::vector<AnnotatedType> types;
    for(const auto &child:children())types.emplace_back(child->data_type(),child->type_annotations());
    return function()->input_types()==types && function()->result_type()==AnnotatedType{data_type(),type_annotations()};
}
StringTrimLeft::InputTypes StringTrimLeft::input_types() const {
    if(function()) {
        InputTypes result;for(const auto &type:function()->input_types())result.push_back(NativeInputType::exact(type.native_type));return result;
    }
    return InputTypes(children().size(),NativeInputType::string());
}
TypeCheckResult StringTrimLeft::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_TRIM_LEFT_NOT_BOUND",{}};
    return {};
}
StringTrimRight::GCArgs StringTrimRight::prepare(PlanningOwnerAccess &access, Children children,
        PlanningBorrow<const NativeScalarFunction> function) {
    if(children.size()!=1 && children.size()!=2)throw std::invalid_argument("StringTrimRight requires one or two children");
    auto origin=capture_origin();std::vector<cppgc::Member<const Expression>> stored;
    for(const auto &child:children) {
        if(!child)throw std::invalid_argument("null StringTrimRight child");
        stored.push_back(access.member(child));
    }
    return {std::move(origin),Fields(std::make_tuple(std::move(stored),access.member(function)))};
}
bool StringTrimRight::binding_matches_input() const {
    if(!function() || !children_resolved())return false;
    std::vector<AnnotatedType> types;
    for(const auto &child:children())types.emplace_back(child->data_type(),child->type_annotations());
    return function()->input_types()==types && function()->result_type()==AnnotatedType{data_type(),type_annotations()};
}
StringTrimRight::InputTypes StringTrimRight::input_types() const {
    if(function()) {
        InputTypes result;for(const auto &type:function()->input_types())result.push_back(NativeInputType::exact(type.native_type));return result;
    }
    return InputTypes(children().size(),NativeInputType::string());
}
TypeCheckResult StringTrimRight::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_TRIM_RIGHT_NOT_BOUND",{}};
    return {};
}
bool StringLPad::binding_matches_input() const {
    if(!function() || !children_resolved())return false;
    std::vector<AnnotatedType> types;
    for(const auto &child:children())types.emplace_back(child->data_type(),child->type_annotations());
    return function()->input_types()==types && function()->result_type()==AnnotatedType{data_type(),type_annotations()};
}
StringLPad::InputTypes StringLPad::input_types() const {
    if(function()) {
        InputTypes result;for(const auto &type:function()->input_types())result.push_back(NativeInputType::exact(type.native_type));return result;
    }
    return {NativeInputType::string(),NativeInputType::exact(duckdb::LogicalType::INTEGER),NativeInputType::string()};
}
TypeCheckResult StringLPad::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_LPAD_NOT_BOUND",{}};
    return {};
}
StringRPad::GCArgs StringRPad::prepare(PlanningOwnerAccess &access, Ptr str, Ptr len) {
    return prepare(access,std::move(str),std::move(len),NodeFactory<Literal>::make(access,duckdb::Value(" ")));
}
bool StringRPad::binding_matches_input() const {
    if(!function() || !children_resolved())return false;
    std::vector<AnnotatedType> types;
    for(const auto &child:children())types.emplace_back(child->data_type(),child->type_annotations());
    return function()->input_types()==types && function()->result_type()==AnnotatedType{data_type(),type_annotations()};
}
StringRPad::InputTypes StringRPad::input_types() const {
    if(function()) {
        InputTypes result;for(const auto &type:function()->input_types())result.push_back(NativeInputType::exact(type.native_type));return result;
    }
    return {NativeInputType::string(),NativeInputType::exact(duckdb::LogicalType::INTEGER),NativeInputType::string()};
}
TypeCheckResult StringRPad::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_RPAD_NOT_BOUND",{}};
    return {};
}
Left::GCArgs Left::prepare(PlanningOwnerAccess &access, Ptr str, Ptr len,
        PlanningBorrow<const NativeScalarFunction> function) {
    if(!str || !len)throw std::invalid_argument("Left requires two parameters");
    auto origin=capture_origin();Ptr replacement;
    if(function)replacement=NodeFactory<ApplyFunctionExpression>::make(access,function,Children{str,len});
    else replacement=NodeFactory<Substring>::make(access,str,NodeFactory<Literal>::make(access,duckdb::Value::INTEGER(1)),len);
    auto children=BinaryLike<RuntimeReplaceable>::prepare_children(access,{str,len});
    return {std::move(origin),std::move(children),Fields(std::make_tuple(access.member(replacement),access.member(function)))};
}
bool Left::binding_matches_input() const {
    if(!function() || !children_resolved() || !replacement()->resolved())return false;
    std::vector<AnnotatedType> types;
    for(const auto &child:children())types.emplace_back(child->data_type(),child->type_annotations());
    return function()->input_types()==types && function()->result_type()==AnnotatedType{left()->data_type(),left()->type_annotations()};
}
Left::InputTypes Left::input_types() const {
    if(function()) {
        InputTypes result;for(const auto &type:function()->input_types())result.push_back(NativeInputType::exact(type.native_type));return result;
    }
    return {NativeInputType::one_of({NativeInputType::string(),NativeInputType::exact(duckdb::LogicalType::BLOB)}),NativeInputType::exact(duckdb::LogicalType::INTEGER)};
}
TypeCheckResult Left::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_LEFT_NOT_BOUND",{}};
    return {};
}
ConcatWs::GCArgs ConcatWs::prepare(PlanningOwnerAccess &access, Children children,
        PlanningBorrow<const NativeScalarFunction> function) {
    if(children.empty())throw std::invalid_argument("ConcatWs requires a separator");
    auto origin=capture_origin();std::vector<cppgc::Member<const Expression>> stored;
    for(const auto &child:children) {
        if(!child)throw std::invalid_argument("null ConcatWs child");
        stored.push_back(access.member(child));
    }
    return {std::move(origin),Fields(std::make_tuple(std::move(stored),access.member(function)))};
}
bool ConcatWs::binding_matches_input() const {
    if(!function() || !children_resolved())return false;
    std::vector<AnnotatedType> types;
    for(const auto &child:children())types.emplace_back(child->data_type(),child->type_annotations());
    return function()->input_types()==types && function()->result_type()==AnnotatedType{data_type(),type_annotations()};
}
ConcatWs::InputTypes ConcatWs::input_types() const {
    if(function()) {
        InputTypes result;for(const auto &type:function()->input_types())result.push_back(NativeInputType::exact(type.native_type));return result;
    }
    InputTypes result{NativeInputType::string()};
    for(size_t i=1;i<children().size();++i)result.push_back(NativeInputType::one_of({NativeInputType::array(),NativeInputType::string()}));
    return result;
}
TypeCheckResult ConcatWs::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_CONCAT_WS_NOT_BOUND",{}};
    return {};
}
std::string ConcatWs::arg_string(int32_t fields) const {std::string text;for(const auto &child:children()){if(!text.empty())text+=", ";text+=child->simple_string(fields);}return text;}
std::string ConcatWs::code_arguments() const {std::string text;for(const auto &child:children()){if(!text.empty())text+=',';text+=child->as_code();}return text;}
AnyTreeNode::JsonFields ConcatWs::json_fields() const {std::string json="[";for(size_t i=0;i<children().size();++i){if(i)json+=',';json+=children()[i]->to_json();}return {{"children",json+']'}};}
Right::GCArgs Right::prepare(PlanningOwnerAccess &access, Ptr str, Ptr len,
        PlanningBorrow<const NativeScalarFunction> function) {
    if(!str || !len)throw std::invalid_argument("Right requires two parameters");
    auto origin=capture_origin();Ptr replacement;
    if(function)replacement=NodeFactory<ApplyFunctionExpression>::make(access,function,Children{str,len});
    else if(str->resolved() && str->data_type().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR))
        replacement=default_replacement(access,str,len);
    auto children=BinaryLike<RuntimeReplaceable>::prepare_children(access,{str,len});
    return {std::move(origin),std::move(children),Fields(std::make_tuple(access.member(replacement),access.member(function)))};
}
Expression::Ptr Right::default_replacement(PlanningOwnerAccess &access, Ptr str, Ptr len) {
    const auto type=str->data_type();
    auto zero=NodeFactory<Literal>::make(access,duckdb::Value::INTEGER(0));
    auto negated=NodeFactory<UnaryMinus>::make(access,len,false);
    auto substring=NodeFactory<Substring>::make(access,str,negated,
        NodeFactory<Literal>::make(access,duckdb::Value::INTEGER(std::numeric_limits<int32_t>::max())));
    auto branch=NodeFactory<If>::make(access,NodeFactory<LessThanOrEqual>::make(access,len,zero),
        NodeFactory<Literal>::make(access,duckdb::Value("").DefaultCastAs(type)),substring);
    return NodeFactory<If>::make(access,NodeFactory<IsNull>::make(access,str),
        NodeFactory<Literal>::make(access,duckdb::Value(type)),branch);
}
Expression::Ptr Right::replacement() const {
    if(function()) {
        const auto *definition=dynamic_cast<const NativeStringSliceDefinition *>(&*function());
        if(!definition || definition->slice_kind()!=NativeStringSliceKind::Right)
            throw std::invalid_argument("Right requires its qualified native definition");
    }
    auto access=execution::CurrentAccess::get();const auto stored=access.local(fields_.get<0>());
    if(stored)return stored;
    // As in Spark's lazy replacement, unresolved source types are only requested
    // when the fallback is inspected, never while constructing the wrapper.
    return default_replacement(access,left(),right());
}
bool Right::binding_matches_input() const {
    if(!function() || !children_resolved() || !replacement()->resolved())return false;
    std::vector<AnnotatedType> types;
    for(const auto &child:children())types.emplace_back(child->data_type(),child->type_annotations());
    return function()->input_types()==types && function()->result_type()==AnnotatedType{left()->data_type(),left()->type_annotations()};
}
Right::InputTypes Right::input_types() const {
    if(function()) {
        InputTypes result;for(const auto &type:function()->input_types())result.push_back(NativeInputType::exact(type.native_type));return result;
    }
    return {NativeInputType::string(),NativeInputType::exact(duckdb::LogicalType::INTEGER)};
}
TypeCheckResult Right::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_RIGHT_NOT_BOUND",{}};
    return {};
}
bool CaseConversionExpression::binding_matches_input() const {
    if(!this->function() || !child()->resolved() || this->function()->kind()!=kind())return false;
    const auto inputs=this->function()->input_types();
    return inputs.size()==1 && inputs[0]==AnnotatedType{child()->data_type(),child()->type_annotations()};
}
duckdb::LogicalType CaseConversionExpression::data_type() const { return this->function()?this->function()->result_type().native_type:child()->data_type(); }
TypeAnnotationsPtr CaseConversionExpression::type_annotations() const { return this->function()?this->function()->result_type().annotations:child()->type_annotations(); }
bool CaseConversionExpression::nullable() const { return !binding_matches_input() || !this->function()->preserves_non_null() || child()->nullable(); }
bool CaseConversionExpression::null_intolerant() const { return binding_matches_input() && this->function()->null_intolerant(); }
bool CaseConversionExpression::deterministic() const { return binding_matches_input() && this->function()->deterministic() && child()->deterministic(); }
bool CaseConversionExpression::foldable() const { return deterministic() && child()->foldable(); }
bool CaseConversionExpression::throwable() const { return !binding_matches_input() || this->function()->throwable() || child()->throwable(); }
TypeCheckResult CaseConversionExpression::check_input_data_types() const {
    const auto check=String2StringExpression<UnaryExpression>::check_input_data_types();
    if(check.is_failure())return check;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"Case conversion requires native binding for its current input",{}};
    return {};
}
bool CaseConversionExpression::same_parameters(const Expression &other) const {
    const auto &node=static_cast<const CaseConversionExpression &>(other);
    return bool(this->function())==bool(node.function()) && (!this->function() || this->function()->equals(*node.function()));
}
bool StringPredicate::binding_matches_input() const {
    return this->function() && children_resolved() && this->function()->kind()==kind() &&
        this->function()->result_type().native_type.EqualsIncludingCollation(duckdb::LogicalType::BOOLEAN) &&
        this->function()->input_types()==std::vector<AnnotatedType>{{left()->data_type(),left()->type_annotations()},{right()->data_type(),right()->type_annotations()}};
}
execution::PlanningBorrow<const StringPredicate> StringPredicate::with_native_definition(Definition function) const {
    auto result=CurrentOrigin::with_origin(origin(),[&]{return rebuild(left(),right(),std::move(function));});result->copy_tags_from(*this);return result;
}
TypeCheckResult StringPredicate::check_input_data_types() const {
    const auto result=Base::check_input_data_types();if(result.is_failure())return result;
    if(!binding_matches_input())return {TypeCheckResult::Kind::Failure,"NATIVE_STRING_PREDICATE_NOT_BOUND",{}};
    return {};
}
bool StringPredicate::nullable() const { return !binding_matches_input() || this->function()->result_nullable() || left()->nullable() || right()->nullable(); }
bool StringPredicate::null_intolerant() const { return binding_matches_input() && this->function()->null_intolerant(); }
bool StringPredicate::deterministic() const { return binding_matches_input() && this->function()->deterministic() && left()->deterministic() && right()->deterministic(); }
bool StringPredicate::foldable() const { return deterministic() && left()->foldable() && right()->foldable(); }
bool StringPredicate::throwable() const { return !binding_matches_input() || this->function()->throwable() || left()->throwable() || right()->throwable(); }
bool StringPredicate::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const StringPredicate &>(expression);
    return bool(this->function())==bool(other.function()) && (!this->function() || this->function()->equals(*other.function()));
}
size_t StringPredicate::parameter_hash() const { return this->function()?this->function()->hash_code():0; }
bool Length::binding_matches_input() const {
    return this->function() && this->function()->kind()==kind() && child()->resolved() &&
        this->function()->input_types()==std::vector<AnnotatedType>{{child()->data_type(),child()->type_annotations()}};
}
execution::PlanningBorrow<const Length> Length::with_native_definition(Definition function) const {
    auto access = execution::CurrentAccess::get();
    auto result=CurrentOrigin::with_origin(origin(),[&]{return NodeFactory<Length>::make(access, child(),std::move(function));});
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
    return this->function()->result_type().native_type;
}
TypeAnnotationsPtr Length::type_annotations() const { return binding_matches_input()?this->function()->result_type().annotations:nullptr; }
bool Length::nullable() const { return !binding_matches_input() || this->function()->result_nullable() || child()->nullable(); }
bool Length::null_intolerant() const { return binding_matches_input() && this->function()->null_intolerant(); }
bool Length::deterministic() const { return binding_matches_input() && this->function()->deterministic() && child()->deterministic(); }
bool Length::foldable() const { return deterministic() && child()->foldable(); }
bool Length::throwable() const { return !binding_matches_input() || this->function()->throwable() || child()->throwable(); }
bool Length::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const Length&>(expression);
    return bool(this->function())==bool(other.function()) && (!this->function() || this->function()->equals(*other.function()));
}
bool BitLength::binding_matches_input() const {
    return this->function() && this->function()->kind()==kind() && child()->resolved() &&
        this->function()->input_types()==std::vector<AnnotatedType>{{child()->data_type(),child()->type_annotations()}};
}
execution::PlanningBorrow<const BitLength> BitLength::with_native_definition(Definition function) const {
    auto access = execution::CurrentAccess::get();
    auto result=CurrentOrigin::with_origin(origin(),[&]{return NodeFactory<BitLength>::make(access, child(),std::move(function));});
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
    return this->function()->result_type().native_type;
}
TypeAnnotationsPtr BitLength::type_annotations() const { return binding_matches_input()?this->function()->result_type().annotations:nullptr; }
bool BitLength::nullable() const { return !binding_matches_input() || this->function()->result_nullable() || child()->nullable(); }
bool BitLength::null_intolerant() const { return binding_matches_input() && this->function()->null_intolerant(); }
bool BitLength::deterministic() const { return binding_matches_input() && this->function()->deterministic() && child()->deterministic(); }
bool BitLength::foldable() const { return deterministic() && child()->foldable(); }
bool BitLength::throwable() const { return !binding_matches_input() || this->function()->throwable() || child()->throwable(); }
bool BitLength::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const BitLength&>(expression);
    return bool(this->function())==bool(other.function()) && (!this->function() || this->function()->equals(*other.function()));
}
bool OctetLength::binding_matches_input() const {
    return this->function() && this->function()->kind()==kind() && child()->resolved() &&
        this->function()->input_types()==std::vector<AnnotatedType>{{child()->data_type(),child()->type_annotations()}};
}
execution::PlanningBorrow<const OctetLength> OctetLength::with_native_definition(Definition function) const {
    auto access = execution::CurrentAccess::get();
    auto result=CurrentOrigin::with_origin(origin(),[&]{return NodeFactory<OctetLength>::make(access, child(),std::move(function));});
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
    return this->function()->result_type().native_type;
}
TypeAnnotationsPtr OctetLength::type_annotations() const { return binding_matches_input()?this->function()->result_type().annotations:nullptr; }
bool OctetLength::nullable() const { return !binding_matches_input() || this->function()->result_nullable() || child()->nullable(); }
bool OctetLength::null_intolerant() const { return binding_matches_input() && this->function()->null_intolerant(); }
bool OctetLength::deterministic() const { return binding_matches_input() && this->function()->deterministic() && child()->deterministic(); }
bool OctetLength::foldable() const { return deterministic() && child()->foldable(); }
bool OctetLength::throwable() const { return !binding_matches_input() || this->function()->throwable() || child()->throwable(); }
bool OctetLength::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const OctetLength&>(expression);
    return bool(this->function())==bool(other.function()) && (!this->function() || this->function()->equals(*other.function()));
}
bool Ascii::binding_matches_input() const {
    return this->function() && this->function()->kind()==kind() && child()->resolved() &&
        this->function()->input_types()==std::vector<AnnotatedType>{{child()->data_type(),child()->type_annotations()}};
}
execution::PlanningBorrow<const Ascii> Ascii::with_native_definition(Definition function) const {
    auto access = execution::CurrentAccess::get();
    auto result=CurrentOrigin::with_origin(origin(),[&]{return NodeFactory<Ascii>::make(access, child(),std::move(function));});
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
    return this->function()->result_type().native_type;
}
TypeAnnotationsPtr Ascii::type_annotations() const { return binding_matches_input()?this->function()->result_type().annotations:nullptr; }
bool Ascii::nullable() const { return !binding_matches_input() || this->function()->result_nullable() || child()->nullable(); }
bool Ascii::null_intolerant() const { return binding_matches_input() && this->function()->null_intolerant(); }
bool Ascii::deterministic() const { return binding_matches_input() && this->function()->deterministic() && child()->deterministic(); }
bool Ascii::foldable() const { return deterministic() && child()->foldable(); }
bool Ascii::throwable() const { return !binding_matches_input() || this->function()->throwable() || child()->throwable(); }
bool Ascii::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const Ascii&>(expression);
    return bool(this->function())==bool(other.function()) && (!this->function() || this->function()->equals(*other.function()));
}
bool Chr::binding_matches_input() const {
    return this->function() && this->function()->kind()==kind() && child()->resolved() &&
        this->function()->input_types()==std::vector<AnnotatedType>{{child()->data_type(),child()->type_annotations()}};
}
execution::PlanningBorrow<const Chr> Chr::with_native_definition(Definition function) const {
    auto access = execution::CurrentAccess::get();
    auto result=CurrentOrigin::with_origin(origin(),[&]{return NodeFactory<Chr>::make(access, child(),std::move(function));});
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
    return this->function()->result_type().native_type;
}
TypeAnnotationsPtr Chr::type_annotations() const { return binding_matches_input()?this->function()->result_type().annotations:nullptr; }
bool Chr::nullable() const { return !binding_matches_input() || this->function()->result_nullable() || child()->nullable(); }
bool Chr::null_intolerant() const { return binding_matches_input() && this->function()->null_intolerant(); }
bool Chr::deterministic() const { return binding_matches_input() && this->function()->deterministic() && child()->deterministic(); }
bool Chr::foldable() const { return deterministic() && child()->foldable(); }
bool Chr::throwable() const { return !binding_matches_input() || this->function()->throwable() || child()->throwable(); }
bool Chr::same_parameters(const Expression &expression) const {
    const auto &other=static_cast<const Chr&>(expression);
    return bool(this->function())==bool(other.function()) && (!this->function() || this->function()->equals(*other.function()));
}
} // namespace lemo::catalyst
