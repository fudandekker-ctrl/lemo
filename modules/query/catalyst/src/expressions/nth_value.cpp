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
// Fixed Spark 4.0.1 NthValue descriptor; no C++ window update/evaluation kernel.
#include "lemo/catalyst/expressions/nth_value.hpp"
#include <limits>
namespace lemo::catalyst {
NthValue::Prepared NthValue::prepare(PlanningOwnerAccess &access, Ptr input, Ptr offset, bool ignore_nulls, Definition definition) {
    auto origin = capture_origin();
    auto children = BinaryLike<AggregateFunction>::prepare_children(access, Children{std::move(input), std::move(offset)});
    return {{std::move(origin), std::move(children), Fields(std::make_tuple(ignore_nulls,
        definition ? access.member(definition) : cppgc::Member<const NativeNthValueDefinition>{}, cppgc::Member<const Expression>{}))}};
}
Expression::Ptr NthValue::default_value() const {
    auto access = execution::CurrentAccess::get();
    std::call_once(default_once_, [&] {
        auto value = NodeFactory<Literal>::make(access, duckdb::Value(input()->data_type()), input()->type_annotations());
        fields_.get<2>() = access.member(value);
    });
    return access.local(fields_.get<2>());
}
TypeCheckResult NthValue::check_input_data_types() const {
    auto check=ExpectsInputTypes::check_input_data_types(Children(children().begin(), children().end()), input_types());
    if (check.is_failure()) return check;
    if (!offset()->foldable()) return {TypeCheckResult::Kind::DataTypeMismatch,"NON_FOLDABLE_INPUT",{{"inputName","offset"},{"inputExpr",offset()->sql()}}};
    const auto value=IntegerLiteral::unapply(*offset());
    if (!value) return {}; // The native binder evaluates/fixes this foldable control before resolution.
    if (*value<=0) return {TypeCheckResult::Kind::DataTypeMismatch,"VALUE_OUT_OF_RANGE",{{"exprName","offset"},{"valueRange","(0, 9223372036854775807]"},{"currentValue",std::to_string(*value)}}};
    return {};
}
bool NthValue::binding_matches_input() const {
    const auto value=IntegerLiteral::unapply(*offset());
    return definition() && definition()->value_window_kind()==NativeValueWindowKind::NthValue && children_resolved() && value && *value==definition()->offset() && ignore_nulls()==definition()->ignore_nulls() &&
        input()->data_type().EqualsIncludingCollation(definition()->input_type());
}
namespace { [[noreturn]] void reject_buffer() { throw std::logic_error("NthValue window state/buffers belong to DuckDB"); } }
duckdb::LogicalType NthValue::agg_buffer_schema() const { reject_buffer(); }
AggregateFunction::BufferAttributes NthValue::agg_buffer_attributes() const { reject_buffer(); }
AggregateFunction::BufferAttributes NthValue::input_agg_buffer_attributes() const { reject_buffer(); }
std::string NthValue::sql() const { return "nth_value("+input()->sql()+", "+offset()->sql()+")"+(ignore_nulls()?" ignore nulls":""); }
std::string NthValue::arg_string(int32_t fields) const { return input()->simple_string(fields)+", "+offset()->simple_string(fields)+(ignore_nulls()?", true":", false"); }
Expression::JsonFields NthValue::json_fields() const { return {{"ignoreNulls",ignore_nulls()?"true":"false"},{"nativeBound",binding_matches_input()?"true":"false"}}; }
Expression::Ptr NthValue::copy_with_children(Children children) const { auto access = execution::CurrentAccess::get(); return NodeFactory<NthValue>::make(access, children.at(0),children.at(1),ignore_nulls(),definition()); }
bool NthValue::same_parameters(const Expression &other) const {
    const auto &nth=static_cast<const NthValue &>(other);
    return ignore_nulls()==nth.ignore_nulls() && ((!definition()&&!nth.definition()) || (definition()&&nth.definition()&&definition()->equals(*nth.definition())));
}
size_t NthValue::parameter_hash() const { return std::hash<bool>{}(ignore_nulls())^(definition()?definition()->hash_code():0); }
LeadLag::GCArgs LeadLag::prepare_lead_lag(PlanningOwnerAccess &access,bool lead,Ptr input,Ptr offset,Ptr value,bool ignore,Definition definition) {
    if(!input)throw std::invalid_argument("Lead/Lag requires its bound input");
    if(!offset)offset=NodeFactory<Literal>::make(access,duckdb::Value::INTEGER(1));
    if(!value)value=NodeFactory<Literal>::make(access,duckdb::Value(input->data_type()),input->type_annotations());
    auto origin=capture_origin();
    Ptr movement;
    const auto count=IntegerLiteral::unapply(*offset);
    if(count && (lead || *count!=std::numeric_limits<int32_t>::min()))
        movement=NodeFactory<Literal>::make(access,duckdb::Value::BIGINT(lead?int64_t(*count):-int64_t(*count)));
    auto children=TernaryLike<AggregateFunction>::prepare_children(access,Children{input,offset,value});
    return {std::move(origin),std::move(children),Fields(std::make_tuple(ignore,
        definition?access.member(definition):cppgc::Member<const NativeNthValueDefinition>{},
        movement?access.member(movement):cppgc::Member<const Expression>{}))};
}
Expression::Ptr LeadLag::offset() const {
    auto access=execution::CurrentAccess::get();const auto value=access.local(fields_.get<2>());
    if(!value)throw std::logic_error("Lead/Lag fake frame requires a frozen source offset");return value;
}
bool LeadLag::binding_matches_input() const {
    if(!dynamic_cast<const Lead *>(this) && !dynamic_cast<const Lag *>(this))return false;
    const auto value=IntegerLiteral::unapply(*input_offset());
    return definition() && children_resolved() && value &&
        definition()->value_window_kind()==(is_lead()?NativeValueWindowKind::Lead:NativeValueWindowKind::Lag) &&
        *value==definition()->offset() && (is_lead() || *value!=std::numeric_limits<int32_t>::min()) &&
        ignore_nulls()==definition()->ignore_nulls() && input()->data_type().EqualsIncludingCollation(definition()->input_type()) &&
        default_value()->data_type().EqualsIncludingCollation(input()->data_type()) &&
        same_type_annotations(default_value()->type_annotations(),input()->type_annotations());
}
TypeCheckResult LeadLag::check_input_data_types() const {
    if(input_offset()->data_type()!=duckdb::LogicalType::INTEGER ||
        (default_value()->data_type()!=duckdb::LogicalType::SQLNULL && !default_value()->data_type().EqualsIncludingCollation(input()->data_type())))
        return {TypeCheckResult::Kind::Failure,"Lead/Lag requires prepared value/default types and INTEGER offset",{}};
    if(!input_offset()->foldable())return {TypeCheckResult::Kind::DataTypeMismatch,"NON_FOLDABLE_INPUT",{{"inputName","offset"}}};
    const auto literal=execution::CurrentAccess::get().cast<const Literal>(input_offset());
    if(literal && (literal->value().IsNull() || (!is_lead() && IntegerLiteral::unapply(*literal)==std::optional<int32_t>(std::numeric_limits<int32_t>::min()))))
        return {TypeCheckResult::Kind::Failure,"Lead/Lag requires a non-NULL representable source frame offset",{}};
    return {};
}
bool LeadLag::accepts_frame(const SpecifiedWindowFrame &frame) const {
    return binding_matches_input() && frame.exclusion()==WindowFrameExclusion::NoOthers && frame.frame_type()==RowFrame && frame.lower()->fast_equals(*offset()) && frame.upper()->fast_equals(*offset());
}
PlanningBorrow<const WindowFrame> LeadLag::frame() const {
    auto access=execution::CurrentAccess::get();const auto movement=offset();
    return NodeFactory<SpecifiedWindowFrame>::make(access,RowFrame,movement,movement,NativeFrameComparison{movement,movement,false});
}
duckdb::LogicalType LeadLag::agg_buffer_schema() const { reject_buffer(); }
AggregateFunction::BufferAttributes LeadLag::agg_buffer_attributes() const { reject_buffer(); }
AggregateFunction::BufferAttributes LeadLag::input_agg_buffer_attributes() const { reject_buffer(); }
std::string LeadLag::sql() const { return pretty_name()+"("+input()->sql()+", "+input_offset()->sql()+", "+default_value()->sql()+")"+(ignore_nulls()?" ignore nulls":""); }
std::string LeadLag::arg_string(int32_t n) const { return input()->simple_string(n)+", "+input_offset()->simple_string(n)+", "+default_value()->simple_string(n); }
Expression::JsonFields LeadLag::json_fields() const { return {{"ignoreNulls",ignore_nulls()?"true":"false"},{"nativeBound",binding_matches_input()?"true":"false"}}; }
bool LeadLag::same_parameters(const Expression &other) const {
    const auto &value=static_cast<const LeadLag &>(other);
    return is_lead()==value.is_lead() && ignore_nulls()==value.ignore_nulls() && ((!definition()&&!value.definition()) ||
        (definition()&&value.definition()&&definition()->equals(*value.definition())));
}
size_t LeadLag::parameter_hash() const { return size_t(is_lead())^size_t(ignore_nulls())^(definition()?definition()->hash_code():0); }
} // namespace lemo::catalyst
