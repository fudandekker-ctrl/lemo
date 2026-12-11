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
#include "lemo/catalyst/optimizer/unwrap_cast_in_binary_comparison.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <limits>
namespace lemo::catalyst {
namespace {
using Expr = Expression::Ptr;
using Id = duckdb::LogicalTypeId;
int signed_width(const duckdb::LogicalType &type) {
    if (type.HasAlias()) return 0;
    switch (type.id()) {
    case Id::TINYINT: return 8;
    case Id::SMALLINT: return 16;
    case Id::INTEGER: return 32;
    case Id::BIGINT: return 64;
    default: return 0;
    }
}
std::pair<int64_t, int64_t> range(int width) {
    switch (width) {
    case 8: return {std::numeric_limits<int8_t>::min(), std::numeric_limits<int8_t>::max()};
    case 16: return {std::numeric_limits<int16_t>::min(), std::numeric_limits<int16_t>::max()};
    case 32: return {std::numeric_limits<int32_t>::min(), std::numeric_limits<int32_t>::max()};
    default: throw std::logic_error("invalid signed widening source width");
    }
}
duckdb::Value narrow_literal(int64_t value, int width) {
    // Called only after the exact signed bounds check; this constructs a
    // constant, it does not execute the removed row conversion in C++.
    switch (width) {
    case 8: return duckdb::Value::TINYINT(static_cast<int8_t>(value));
    case 16: return duckdb::Value::SMALLINT(static_cast<int16_t>(value));
    case 32: return duckdb::Value::INTEGER(static_cast<int32_t>(value));
    default: throw std::logic_error("invalid signed widening literal width");
    }
}
bool valid_boolean_order(const std::pair<int,int> &order) {
    return order==std::make_pair(-1,-1) || order==std::make_pair(0,-1) || order==std::make_pair(1,-1) ||
        order==std::make_pair(1,0) || order==std::make_pair(1,1);
}
Expr null_preserving(const Expr &source, bool truth) {
    auto access = CurrentAccess::get();
    const auto missing = NodeFactory<Literal>::make(access, duckdb::Value(duckdb::LogicalType::BOOLEAN));
    if (truth) return NodeFactory<Or>::make(access, NodeFactory<IsNotNull>::make(access, source), missing);
    return NodeFactory<And>::make(access, NodeFactory<IsNull>::make(access, source), missing);
}
}
Expression::Ptr UnwrapCastInBinaryComparison::unwrap(const Expr &expression) const {
    auto access = CurrentAccess::get();
    const auto comparison = access.cast<const BinaryComparison>(expression);
    if (!comparison) return unwrap_membership(expression);
    if (!comparison->binding_matches_input() || !comparison->deterministic()) return expression;
    const auto numeric = FieldRead<NumericStored>::read(access, fields_.get<12>());
    if (numeric) {
        const auto conversion = access.cast<const Cast>(access.cast<const Literal>(comparison->left()) ? comparison->right() : comparison->left());
        if (conversion && (conversion->data_type().IsNumeric())) return simplify_numeric_comparison(comparison);
    }
    const auto temporal = FieldRead<TemporalStored>::read(access, fields_.get<14>());
    if (temporal) {
        const auto result = unwrap_temporal(comparison);
        if (result != comparison) return result;
    }
    const auto decimal_cast=access.cast<const Cast>(access.cast<const Literal>(comparison->left())?comparison->right():comparison->left());
    if (decimal_cast && decimal_cast->data_type().id()==Id::DECIMAL && (decimal_cast->child()->data_type().id()==Id::DECIMAL || signed_width(decimal_cast->child()->data_type())))
        return unwrap_decimal(comparison);
    const bool boolean_decimal=decimal_cast && decimal_cast->data_type().id()==Id::DECIMAL &&
        decimal_cast->child()->data_type()==duckdb::LogicalType::BOOLEAN;
    const bool boolean_float = decimal_cast && decimal_cast->child()->data_type() == duckdb::LogicalType::BOOLEAN &&
        (decimal_cast->data_type().id() == Id::FLOAT || decimal_cast->data_type().id() == Id::DOUBLE);
    if (boolean_decimal || boolean_float) {
        if (decimal_cast->child()->throwable() || comparison->native_binding()->can_throw) return expression;
    } else if (comparison->throwable()) return expression;
    const bool reversed = bool(access.cast<const Literal>(comparison->left()));
    const auto conversion = access.cast<const Cast>(reversed ? comparison->right() : comparison->left());
    const auto literal = access.cast<const Literal>(reversed ? comparison->left() : comparison->right());
    if (!conversion || !literal || literal->value().IsNull() || !conversion->binding_matches_input() ||
            conversion->is_try_cast() || conversion->child()->foldable()) return expression;
    const auto source = conversion->child();
    const int width = signed_width(source->data_type());
    const int target_width = signed_width(conversion->data_type());
    const bool eq = bool(access.cast<const EqualTo>(comparison));
    const bool safe = bool(access.cast<const EqualNullSafe>(comparison));
    const bool gt = bool(access.cast<const GreaterThan>(comparison));
    const bool ge = bool(access.cast<const GreaterThanOrEqual>(comparison));
    const bool lt = bool(access.cast<const LessThan>(comparison));
    const bool le = bool(access.cast<const LessThanOrEqual>(comparison));
    if (!eq && !safe && !gt && !ge && !lt && !le) return expression;
    const bool floating_target = conversion->data_type().id() == Id::FLOAT || conversion->data_type().id() == Id::DOUBLE;
    if ((floating_target || boolean_decimal) && source->data_type()==duckdb::LogicalType::BOOLEAN) {
        const auto qualification=FieldRead<BooleanStored>::read(access,fields_.get<7>());
        const auto classify=FieldRead<BooleanOrderStored>::read(access,fields_.get<8>());
        if (!qualification || !classify || !qualification(conversion)) return expression;
        const auto order=classify(conversion,literal);
        if (!order) return expression;
        if (!valid_boolean_order(*order)) throw std::logic_error("invalid Boolean floating order proof");
        const bool greater=reversed?(lt||le):(gt||ge), less=reversed?(gt||ge):(lt||le);
        if (order->first<0 || order->second>0) {
            if (safe) return Literal::false_literal();
            return null_preserving(source,(greater && order->first<0)||(less && order->second>0));
        }
        if (order->first>0 && order->second<0) {
            if (safe) return Literal::false_literal();
            if (eq) return null_preserving(source,false);
            return greater?source:Expr(NodeFactory<Not>::make(access,source));
        }
        const bool maximum=order->second==0;
        const bool strict_greater=reversed?lt:gt, strict_less=reversed?gt:lt;
        if ((maximum && strict_greater)||(!maximum && strict_less)) return null_preserving(source,false);
        if ((maximum && less && !strict_less)||(!maximum && greater && !strict_greater)) return null_preserving(source,true);
        const auto value=NodeFactory<Literal>::make(access,duckdb::Value::BOOLEAN(maximum));
        const Expr left=reversed?Expr(value):source, right=reversed?source:Expr(value);
        const PlanningBorrow<const BinaryComparison> request=safe?PlanningBorrow<const BinaryComparison>(NodeFactory<EqualNullSafe>::make(access,left,right)):
            PlanningBorrow<const BinaryComparison>(NodeFactory<EqualTo>::make(access,left,right));
        const auto bind=binder();
        if (!bind) throw std::logic_error("UnwrapCastInBinaryComparison requires native comparison binding");
        const auto result=bind(request);
        if (!result || typeid(*result)!=typeid(*request) || !result->binding_matches_input() || result->left()!=left || result->right()!=right ||
                !result->resolved() || !result->deterministic() || result->throwable()) throw std::logic_error("UnwrapCastInBinaryComparison received incompatible native binding");
        return ((maximum && strict_less)||(!maximum && strict_greater))?Expr(NodeFactory<Not>::make(access,result)):Expr(result);
    }
    if (floating_target) {
        const auto proof = FieldRead<FloatingStored>::read(access, fields_.get<3>());
        // Missing optional qualification leaves the conservative original plan.
        if (!proof) return expression;
        auto value = proof(conversion, literal);
        int rounding = 0;
        if (!value) {
            const auto rounded = FieldRead<RoundedStored>::read(access, fields_.get<5>());
            if (!rounded) return expression;
            const auto result = rounded(conversion, literal);
            if (!result) return expression;
            if (result->second != -1 && result->second != 1)
                throw std::logic_error("invalid floating rounding direction");
            value = result->first; rounding = result->second;
        }
        if (value->IsNull() || !value->type().EqualsIncludingCollation(source->data_type()))
            throw std::logic_error("UnwrapCastInBinaryComparison received incompatible floating literal proof");
        const auto narrowed = NodeFactory<Literal>::make(access, *value);
        if (rounding && safe) return Literal::false_literal();
        if (rounding && eq) return null_preserving(source, false);
        auto request = access.cast<const BinaryComparison>(comparison->with_new_children(
            reversed ? Expression::Children{narrowed, source} : Expression::Children{source, narrowed}));
        if (rounding) {
            const bool greater = reversed ? (lt || le) : (gt || ge);
            const Expr left = reversed ? Expr(narrowed) : source, right = reversed ? source : Expr(narrowed);
            if (greater && rounding < 0) request = reversed ? PlanningBorrow<const BinaryComparison>(NodeFactory<LessThanOrEqual>::make(access,left,right)) : PlanningBorrow<const BinaryComparison>(NodeFactory<GreaterThanOrEqual>::make(access,left,right));
            else if (greater) request = reversed ? PlanningBorrow<const BinaryComparison>(NodeFactory<LessThan>::make(access,left,right)) : PlanningBorrow<const BinaryComparison>(NodeFactory<GreaterThan>::make(access,left,right));
            else if (rounding < 0) request = reversed ? PlanningBorrow<const BinaryComparison>(NodeFactory<GreaterThan>::make(access,left,right)) : PlanningBorrow<const BinaryComparison>(NodeFactory<LessThan>::make(access,left,right));
            else request = reversed ? PlanningBorrow<const BinaryComparison>(NodeFactory<GreaterThanOrEqual>::make(access,left,right)) : PlanningBorrow<const BinaryComparison>(NodeFactory<LessThanOrEqual>::make(access,left,right));
        }
        bool negate_endpoint = false;
        if (!rounding && source->data_type() == duckdb::LogicalType::FLOAT && conversion->data_type() == duckdb::LogicalType::DOUBLE) {
            const auto classify = FieldRead<EndpointStored>::read(access, fields_.get<6>());
            const int endpoint = classify ? classify(conversion, literal) : 0;
            if (endpoint < -1 || endpoint > 1) throw std::logic_error("invalid floating endpoint proof");
            const bool greater = reversed ? (lt || le) : (gt || ge);
            const bool less = reversed ? (gt || ge) : (lt || le);
            const bool strict_greater = reversed ? lt : gt;
            const bool strict_less = reversed ? gt : lt;
            if ((endpoint == 1 && strict_greater) || (endpoint == -1 && strict_less)) return null_preserving(source, false);
            if ((endpoint == 1 && less && !strict_less) || (endpoint == -1 && greater && !strict_greater)) return null_preserving(source, true);
            if (endpoint && (greater || less)) {
                negate_endpoint = (endpoint == 1 && strict_less) || (endpoint == -1 && strict_greater);
                request = NodeFactory<EqualTo>::make(access, request->left(), request->right());
            }
        }
        const auto bind = binder();
        if (!bind) throw std::logic_error("UnwrapCastInBinaryComparison requires native comparison binding");
        const auto result = bind(request);
        if (!result || typeid(*result) != typeid(*request) || !result->binding_matches_input() ||
                result->left() != request->left() || result->right() != request->right() ||
                !result->resolved() || !result->deterministic() || result->throwable())
            throw std::logic_error("UnwrapCastInBinaryComparison received incompatible native binding");
        return negate_endpoint ? Expr(NodeFactory<Not>::make(access, result)) : Expr(result);
    }
    const bool boolean_source = source->data_type() == duckdb::LogicalType::BOOLEAN;
    if (boolean_source) {
        const auto qualification = FieldRead<BooleanStored>::read(access, fields_.get<7>());
        if (!target_width || !qualification || !qualification(conversion)) return expression;
    } else if (!width || target_width <= width || !conversion->native_binding()->safe_numeric_widening) return expression;
    if (!conversion->data_type().EqualsIncludingCollation(literal->data_type())) return expression;
    const auto bounds = boolean_source ? std::make_pair(int64_t(0), int64_t(1)) : range(width);
    const int64_t value = literal->value().GetValue<int64_t>();
    if (value < bounds.first || value > bounds.second) {
        if (safe) return Literal::false_literal();
        const bool source_greater = reversed ? (lt || le) : (gt || ge);
        const bool source_less = reversed ? (gt || ge) : (lt || le);
        const bool truth = (source_greater && value < bounds.first) || (source_less && value > bounds.second);
        return null_preserving(source, truth);
    }
    const auto narrowed = NodeFactory<Literal>::make(access, boolean_source ? duckdb::Value::BOOLEAN(value != 0) : narrow_literal(value, width));
    const bool source_greater = reversed ? (lt || le) : (gt || ge);
    const bool source_less = reversed ? (gt || ge) : (lt || le);
    const bool strict_greater = reversed ? lt : gt;
    const bool strict_less = reversed ? gt : lt;
    const bool maximum = value == bounds.second;
    const bool minimum = value == bounds.first;
    if ((maximum && strict_greater) || (minimum && strict_less)) return null_preserving(source, false);
    if ((maximum && source_less && !strict_less) || (minimum && source_greater && !strict_greater))
        return null_preserving(source, true);
    const bool endpoint_ordering = (minimum || maximum) && (source_greater || source_less);
    const bool negate = (maximum && strict_less) || (minimum && strict_greater);
    const Expr left = reversed ? Expr(narrowed) : source;
    const Expr right = reversed ? source : Expr(narrowed);
    const auto request = endpoint_ordering ? PlanningBorrow<const BinaryComparison>(NodeFactory<EqualTo>::make(access, left, right)) :
        access.cast<const BinaryComparison>(comparison->with_new_children({left, right}));
    const auto bind = binder();
    if (!bind) throw std::logic_error("UnwrapCastInBinaryComparison requires native comparison binding");
    const auto result = bind(request);
    if (!result || typeid(*result) != typeid(*request) || !result->binding_matches_input() ||
            result->left() != request->left() || result->right() != request->right() ||
            !result->resolved() || !result->deterministic() || result->throwable())
        throw std::logic_error("UnwrapCastInBinaryComparison received incompatible native binding");
    return negate ? Expr(NodeFactory<Not>::make(access, result)) : Expr(result);
}
PlanningBorrow<const BinaryComparison> UnwrapCastInBinaryComparison::bind_replacement(
        const PlanningBorrow<const BinaryComparison> &request) const {
    const auto bind = binder();
    if (!bind) throw std::logic_error("UnwrapCastInBinaryComparison requires native comparison binding");
    const auto result = bind(request);
    if (!result || typeid(*result) != typeid(*request) || !result->binding_matches_input() ||
            result->left() != request->left() || result->right() != request->right() ||
            !result->resolved() || !result->deterministic() || result->throwable())
        throw std::logic_error("UnwrapCastInBinaryComparison received incompatible native binding");
    return result;
}
Expression::Ptr UnwrapCastInBinaryComparison::simplify_numeric_comparison(
        const PlanningBorrow<const BinaryComparison> &comparison) const {
    auto access = CurrentAccess::get();
    const bool reversed = bool(access.cast<const Literal>(comparison->left()));
    const auto conversion = access.cast<const Cast>(reversed ? comparison->right() : comparison->left());
    const auto literal = access.cast<const Literal>(reversed ? comparison->left() : comparison->right());
    const auto qualify = FieldRead<NumericQualificationStored>::read(access, fields_.get<13>());
    if (!conversion || !literal || literal->value().IsNull() || !comparison->binding_matches_input() ||
            !comparison->deterministic() || comparison->native_binding()->can_throw || !qualify || !qualify(conversion)) return comparison;
    const auto proof = FieldRead<NumericStored>::read(access, fields_.get<12>());
    const auto evaluation = proof(conversion, literal);
    if (!evaluation) return comparison;
    const auto &[inverse, min_cmp, max_cmp, cmp] = *evaluation;
    if (min_cmp < -1 || min_cmp > 1 || max_cmp < -1 || max_cmp > 1 || cmp < -1 || cmp > 1 ||
            !inverse || inverse->IsNull() || !inverse->type().EqualsIncludingCollation(conversion->child()->data_type()))
        throw std::logic_error("invalid numeric unwrap evaluation");
    const auto source = conversion->child();
    const auto narrowed = NodeFactory<Literal>::make(access, *inverse);
    const bool eq = bool(access.cast<const EqualTo>(comparison));
    const bool safe = bool(access.cast<const EqualNullSafe>(comparison));
    const bool gt = bool(access.cast<const GreaterThan>(comparison)), ge = bool(access.cast<const GreaterThanOrEqual>(comparison));
    const bool lt = bool(access.cast<const LessThan>(comparison)), le = bool(access.cast<const LessThanOrEqual>(comparison));
    if (!eq && !safe && !gt && !ge && !lt && !le) return comparison;
    // Spark's swap / unwrapCast / swap canonicalization, expressed without
    // binding intermediate comparison trees that will never be executed.
    const bool greater = reversed ? (lt || le) : (gt || ge);
    const bool less = reversed ? (gt || ge) : (lt || le);
    const bool strict_greater = reversed ? lt : gt, strict_less = reversed ? gt : lt;
    const auto make = [&](int op) -> PlanningBorrow<const BinaryComparison> {
        const Expr left = reversed ? Expr(narrowed) : source, right = reversed ? source : Expr(narrowed);
        if (reversed) { if (op == 2) op = 4; else if (op == 3) op = 5; else if (op == 4) op = 2; else if (op == 5) op = 3; }
        switch (op) {
        case 0: return NodeFactory<EqualTo>::make(access, left, right);
        case 1: return NodeFactory<EqualNullSafe>::make(access, left, right);
        case 2: return NodeFactory<GreaterThan>::make(access, left, right);
        case 3: return NodeFactory<GreaterThanOrEqual>::make(access, left, right);
        case 4: return NodeFactory<LessThan>::make(access, left, right);
        case 5: return NodeFactory<LessThanOrEqual>::make(access, left, right);
        default: throw std::logic_error("invalid numeric comparison operation");
        }
    };
    // simplifyNumericComparison: range first, then inverse and round trip.
    if (max_cmp > 0 || min_cmp < 0) {
        if (safe) return Literal::false_literal();
        return null_preserving(source, (greater && min_cmp < 0) || (less && max_cmp > 0));
    }
    if (max_cmp == 0 || min_cmp == 0) {
        const bool maximum = max_cmp == 0;
        if ((maximum && strict_greater) || (!maximum && strict_less)) return null_preserving(source, false);
        if ((maximum && less && !strict_less) || (!maximum && greater && !strict_greater)) return null_preserving(source, true);
        const auto equality = bind_replacement(make(safe ? 1 : 0));
        if ((maximum && strict_less) || (!maximum && strict_greater)) return NodeFactory<Not>::make(access, equality);
        return equality;
    }
    if (cmp == 0) return bind_replacement(make(eq ? 0 : safe ? 1 : greater ? (strict_greater ? 2 : 3) : (strict_less ? 4 : 5)));
    if (safe) return Literal::false_literal();
    if (eq) return null_preserving(source, false);
    return bind_replacement(make(greater ? (cmp < 0 ? 3 : 2) : (cmp < 0 ? 4 : 5)));
}
Expression::Ptr UnwrapCastInBinaryComparison::unwrap_temporal(
        const PlanningBorrow<const BinaryComparison> &comparison) const {
    auto access = CurrentAccess::get();
    const bool reversed = bool(access.cast<const Literal>(comparison->left()));
    const auto conversion = access.cast<const Cast>(reversed ? comparison->right() : comparison->left());
    const auto literal = access.cast<const Literal>(reversed ? comparison->left() : comparison->right());
    if (!conversion || !literal || literal->value().IsNull() || !comparison->deterministic() ||
            !comparison->binding_matches_input() || comparison->native_binding()->can_throw) return comparison;
    const auto proof = FieldRead<TemporalStored>::read(access, fields_.get<14>());
    const auto evaluation = proof(conversion, literal);
    if (!evaluation) return comparison;
    const auto source = conversion->child();
    const auto &values = evaluation->first;
    if (values.empty() || values.size() > 2) throw std::logic_error("invalid temporal unwrap evaluation");
    for (const auto &value : values) if (value.IsNull() || !value.type().EqualsIncludingCollation(source->data_type()))
        throw std::logic_error("invalid temporal unwrap literal");
    const bool eq = bool(access.cast<const EqualTo>(comparison)), safe = bool(access.cast<const EqualNullSafe>(comparison));
    const bool gt = bool(access.cast<const GreaterThan>(comparison)), ge = bool(access.cast<const GreaterThanOrEqual>(comparison));
    const bool lt = bool(access.cast<const LessThan>(comparison)), le = bool(access.cast<const LessThanOrEqual>(comparison));
    if (!eq && !safe && !gt && !ge && !lt && !le) return comparison;
    const bool greater = reversed ? (lt || le) : (gt || ge), less = reversed ? (gt || ge) : (lt || le);
    const bool strict_greater = reversed ? lt : gt, strict_less = reversed ? gt : lt;
    const auto make = [&](int op, size_t index) -> Expr {
        if (index >= values.size()) throw std::logic_error("missing temporal boundary");
        const auto boundary = NodeFactory<Literal>::make(access, values[index]);
        const Expr left = reversed ? Expr(boundary) : source, right = reversed ? source : Expr(boundary);
        if (reversed) { if (op == 2) op = 4; else if (op == 3) op = 5; else if (op == 4) op = 2; else if (op == 5) op = 3; }
        PlanningBorrow<const BinaryComparison> request;
        switch (op) {
        case 0: request = NodeFactory<EqualTo>::make(access, left, right); break;
        case 1: request = NodeFactory<EqualNullSafe>::make(access, left, right); break;
        case 2: request = NodeFactory<GreaterThan>::make(access, left, right); break;
        case 3: request = NodeFactory<GreaterThanOrEqual>::make(access, left, right); break;
        case 4: request = NodeFactory<LessThan>::make(access, left, right); break;
        case 5: request = NodeFactory<LessThanOrEqual>::make(access, left, right); break;
        default: throw std::logic_error("invalid temporal comparison operation");
        }
        return bind_replacement(request);
    };
    if (conversion->data_type().id() == Id::DATE) {
        // Spark unwrapDateToTimestamp: [day, next day), nullable <=> stays.
        if (safe && source->nullable()) return comparison;
        if (eq || safe) return NodeFactory<And>::make(access, make(3, 0), make(4, 1));
        if (greater) return make(3, strict_greater ? 1 : 0);
        return make(4, strict_less ? 0 : 1);
    }
    if (source->data_type().id() == Id::DATE) {
        // Spark unwrapTimestampToDate. Native DATE->TIMESTAMP currently
        // fails the whole-column overflow qualification; retain that cast.
        const bool midnight = evaluation->second;
        if (eq || safe) return midnight ? make(safe ? 1 : 0, 0) : (safe ? Expr(Literal::false_literal()) : null_preserving(source, false));
        if (greater) return make(strict_greater || !midnight ? 2 : 3, 0);
        if (less) return make(strict_less && midnight ? 4 : 5, 0);
    }
    // Timestamp/Timestamp_NTZ: the native proof checks the constant round trip.
    if (!evaluation->second) return comparison;
    return make(eq ? 0 : safe ? 1 : greater ? (strict_greater ? 2 : 3) : (strict_less ? 4 : 5), 0);
}
Expression::Ptr UnwrapCastInBinaryComparison::unwrap_decimal(const PlanningBorrow<const BinaryComparison> &comparison) const {
    auto access=CurrentAccess::get();
    if (!comparison->binding_matches_input() || !comparison->deterministic() || comparison->native_binding()->can_throw) return comparison;
    const bool reversed=bool(access.cast<const Literal>(comparison->left()));
    const auto conversion=access.cast<const Cast>(reversed?comparison->right():comparison->left());
    const auto literal=access.cast<const Literal>(reversed?comparison->left():comparison->right());
    if (!conversion || !literal || literal->value().IsNull() || !conversion->binding_matches_input() ||
            conversion->is_try_cast() || conversion->child()->foldable() || conversion->child()->throwable()) return comparison;
    const auto proof=FieldRead<DecimalStored>::read(access,fields_.get<9>());
    if (!proof) return comparison;
    auto value=proof(conversion,literal);
    int rounding=0;
    if (!value) {
        // Signed integral -> Decimal is currently the exact-only source slice.
        if (conversion->child()->data_type().id()!=Id::DECIMAL) return comparison;
        const auto rounded=FieldRead<RoundedDecimalStored>::read(access,fields_.get<11>());
        if (!rounded) return comparison;
        const auto result=rounded(conversion,literal);
        if (!result) return comparison;
        if (result->second!=-1 && result->second!=1) throw std::logic_error("invalid Decimal rounding direction");
        value=result->first;rounding=result->second;
    }
    const auto source=conversion->child();
    if (value->IsNull() || !value->type().EqualsIncludingCollation(source->data_type()))
        throw std::logic_error("incompatible Decimal literal proof");
    const auto narrowed=NodeFactory<Literal>::make(access,*value);
    auto request=access.cast<const BinaryComparison>(comparison->with_new_children(
        reversed?Expression::Children{narrowed,source}:Expression::Children{source,narrowed}));
    if (rounding) {
        if (access.cast<const EqualNullSafe>(comparison)) return Literal::false_literal();
        if (access.cast<const EqualTo>(comparison)) return null_preserving(source,false);
        const bool gt=bool(access.cast<const GreaterThan>(comparison)),ge=bool(access.cast<const GreaterThanOrEqual>(comparison));
        const bool lt=bool(access.cast<const LessThan>(comparison)),le=bool(access.cast<const LessThanOrEqual>(comparison));
        if (!gt && !ge && !lt && !le) return comparison;
        const bool greater=reversed?(lt||le):(gt||ge);
        const Expr left=reversed?Expr(narrowed):source,right=reversed?source:Expr(narrowed);
        if (greater && rounding<0) request=reversed?PlanningBorrow<const BinaryComparison>(NodeFactory<LessThanOrEqual>::make(access,left,right)):PlanningBorrow<const BinaryComparison>(NodeFactory<GreaterThanOrEqual>::make(access,left,right));
        else if (greater) request=reversed?PlanningBorrow<const BinaryComparison>(NodeFactory<LessThan>::make(access,left,right)):PlanningBorrow<const BinaryComparison>(NodeFactory<GreaterThan>::make(access,left,right));
        else if (rounding<0) request=reversed?PlanningBorrow<const BinaryComparison>(NodeFactory<GreaterThan>::make(access,left,right)):PlanningBorrow<const BinaryComparison>(NodeFactory<LessThan>::make(access,left,right));
        else request=reversed?PlanningBorrow<const BinaryComparison>(NodeFactory<GreaterThanOrEqual>::make(access,left,right)):PlanningBorrow<const BinaryComparison>(NodeFactory<LessThanOrEqual>::make(access,left,right));
    }
    const auto bind=binder();
    if (!bind) throw std::logic_error("UnwrapCastInBinaryComparison requires native comparison binding");
    const auto result=bind(request);
    if (!result || typeid(*result)!=typeid(*request) || !result->binding_matches_input() ||
            result->left()!=request->left() || result->right()!=request->right() ||
            !result->resolved() || !result->deterministic() || result->throwable())
        throw std::logic_error("UnwrapCastInBinaryComparison received incompatible native binding");
    return result;
}
Expression::Ptr UnwrapCastInBinaryComparison::unwrap_membership(const Expr &expression) const {
    auto access = CurrentAccess::get();
    const auto in = access.cast<const In>(expression);
    const auto set = access.cast<const InSet>(expression);
    if ((!in && !set) || !expression->deterministic()) return expression;
    if (in && (!in->binding_matches_input() || in->list().empty())) return expression;
    if (set && (!set->binding_matches_input() || set->hset().empty())) return expression;
    const auto conversion = access.cast<const Cast>(in ? in->value() : set->child());
    if (!conversion || !conversion->binding_matches_input() || conversion->is_try_cast() ||
            conversion->child()->foldable()) return expression;
    const auto source = conversion->child();
    const auto numeric_proof = FieldRead<NumericStored>::read(access, fields_.get<12>());
    const auto numeric_qualification = FieldRead<NumericQualificationStored>::read(access, fields_.get<13>());
    const bool complete_numeric = bool(numeric_proof);
    if (complete_numeric && (!numeric_qualification || !numeric_qualification(conversion) || source->throwable() ||
            (in ? in->native_binding()->can_throw : set->native_binding()->can_throw))) return expression;
    const bool decimal=conversion->data_type().id()==Id::DECIMAL &&
        (source->data_type().id()==Id::DECIMAL || signed_width(source->data_type()));
    const bool boolean_decimal=source->data_type()==duckdb::LogicalType::BOOLEAN && conversion->data_type().id()==Id::DECIMAL;
    const bool boolean_float = source->data_type() == duckdb::LogicalType::BOOLEAN &&
        (conversion->data_type().id() == Id::FLOAT || conversion->data_type().id() == Id::DOUBLE);
    if (complete_numeric) { /* Independently qualified native column domain. */ }
    else if (decimal || boolean_decimal || boolean_float) {
        if (source->throwable() || (in?in->native_binding()->can_throw:set->native_binding()->can_throw)) return expression;
    } else if (expression->throwable()) return expression;
    const int width = signed_width(source->data_type());
    const bool floating = conversion->data_type().id() == Id::FLOAT || conversion->data_type().id() == Id::DOUBLE;
    const bool boolean_source = source->data_type() == duckdb::LogicalType::BOOLEAN;
    if (complete_numeric) { /* Source canUnwrapCast was checked above. */ }
    else if (boolean_source) {
        if (!signed_width(conversion->data_type()) && !floating && !boolean_decimal) return expression;
    } else if (!floating && !decimal && (!width || signed_width(conversion->data_type()) <= width ||
            !conversion->native_binding()->safe_numeric_widening)) return expression;
    std::vector<duckdb::Value> values;
    if (in) {
        for (const auto &item : in->list()) {
            const auto literal = access.cast<const Literal>(item);
            if (!literal) return expression;
            values.push_back(literal->value());
        }
    } else for (const auto &item : set->hset()) values.push_back(item);
    if (!complete_numeric && boolean_source) {
        const auto qualification = FieldRead<BooleanStored>::read(access, fields_.get<7>());
        if (!qualification || !qualification(conversion)) return expression;
    }
    const auto decimal_proof=FieldRead<DecimalStored>::read(access,fields_.get<9>());
    if (!complete_numeric && decimal) {
        const auto qualification=FieldRead<DecimalQualificationStored>::read(access,fields_.get<10>());
        if (!decimal_proof || !qualification || !qualification(conversion)) return expression;
    }
    const auto proof = FieldRead<FloatingStored>::read(access, fields_.get<3>());
    const auto boolean_order=FieldRead<BooleanOrderStored>::read(access,fields_.get<8>());
    if (!complete_numeric && boolean_source && (floating || boolean_decimal) && !boolean_order) return expression;
    if (!complete_numeric && floating && !boolean_source) {
        const auto qualification = FieldRead<QualificationStored>::read(access, fields_.get<4>());
        // A failed constant round trip is not proof that the column domain is
        // lossless. Qualify once before discarding any nonmatching values.
        if (!proof || !qualification || !qualification(conversion)) return expression;
    }
    std::vector<duckdb::Value> nulls, narrowed;
    for (const auto &value : values) {
        if (!value.type().EqualsIncludingCollation(conversion->data_type())) return expression;
        if (value.IsNull()) nulls.emplace_back(source->data_type());
        else if (complete_numeric) {
            const auto evaluation = numeric_proof(conversion, NodeFactory<Literal>::make(access, value));
            if (!evaluation) continue; // Qualified column; failed inverse cannot match.
            const auto &[inverse, min_cmp, max_cmp, cmp] = *evaluation;
            if (min_cmp < -1 || min_cmp > 1 || max_cmp < -1 || max_cmp > 1 || cmp < -1 || cmp > 1)
                throw std::logic_error("invalid numeric membership evaluation");
            if (min_cmp < 0 || max_cmp > 0 || cmp != 0) continue;
            if (!inverse || inverse->IsNull() || !inverse->type().EqualsIncludingCollation(source->data_type()))
                throw std::logic_error("incompatible numeric membership literal");
            narrowed.push_back(*inverse);
        } else if (decimal) {
            const auto inverse=decimal_proof(conversion,NodeFactory<Literal>::make(access,value));
            if (!inverse) continue;
            if (inverse->IsNull() || !inverse->type().EqualsIncludingCollation(source->data_type())) throw std::logic_error("incompatible Decimal literal proof");
            narrowed.push_back(*inverse);
        } else if ((floating || boolean_decimal) && boolean_source) {
            const auto order=boolean_order(conversion,NodeFactory<Literal>::make(access,value));
            if (!order) return expression;
            if (!valid_boolean_order(*order)) throw std::logic_error("invalid Boolean floating order proof");
            if (order->first==0 || order->second==0) narrowed.push_back(duckdb::Value::BOOLEAN(order->second==0));
        } else if (floating) {
            const auto inverse = proof(conversion, NodeFactory<Literal>::make(access, value));
            if (!inverse) continue; // Qualified column: this constant cannot match.
            if (inverse->IsNull() || !inverse->type().EqualsIncludingCollation(source->data_type()))
                throw std::logic_error("UnwrapCastInBinaryComparison received incompatible floating literal proof");
            narrowed.push_back(*inverse);
        } else {
            const auto bounds = boolean_source ? std::make_pair(int64_t(0), int64_t(1)) : range(width);
            const int64_t integer = value.GetValue<int64_t>();
            if (integer >= bounds.first && integer <= bounds.second)
                narrowed.push_back(boolean_source ? duckdb::Value::BOOLEAN(integer != 0) : narrow_literal(integer, width));
        }
    }
    nulls.insert(nulls.end(), narrowed.begin(), narrowed.end());
    if (nulls.empty()) return null_preserving(source, false);
    if (in) {
        Expression::Children list;
        for (const auto &value : nulls) list.push_back(NodeFactory<Literal>::make(access, value));
        const auto request = NodeFactory<In>::make(access, source, list, in->legacy_null_in_empty_behavior());
        const auto bind = FieldRead<InStored>::read(access, fields_.get<1>());
        if (!bind) throw std::logic_error("UnwrapCastInBinaryComparison requires native In binding");
        const auto result = bind(request);
        if (!result || result->value() != source || !result->binding_matches_input() ||
                result->legacy_null_in_empty_behavior() != request->legacy_null_in_empty_behavior() ||
                result->list().to_vector() != list || !result->resolved() || !result->deterministic() || result->throwable())
            throw std::logic_error("UnwrapCastInBinaryComparison received incompatible native In binding");
        return result;
    }
    const auto request = NodeFactory<InSet>::make(access, source, LiteralValueSet(std::move(nulls)), set->legacy_null_in_empty_behavior());
    const auto bind = FieldRead<InSetStored>::read(access, fields_.get<2>());
    if (!bind) throw std::logic_error("UnwrapCastInBinaryComparison requires native InSet binding");
    const auto result = bind(request);
    if (!result || result->child() != source || !result->binding_matches_input() ||
            result->legacy_null_in_empty_behavior() != request->legacy_null_in_empty_behavior() ||
            !(result->hset() == request->hset()) || !result->resolved() || !result->deterministic() || result->throwable())
        throw std::logic_error("UnwrapCastInBinaryComparison received incompatible native InSet binding");
    return result;
}
LogicalPlan::Ptr UnwrapCastInBinaryComparison::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null UnwrapCastInBinaryComparison plan");
    const auto relevant = [](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::BINARY_COMPARISON) ||
        bits.contains_pattern(TreePattern::IN) || bits.contains_pattern(TreePattern::INSET); };
    return plan->transform_with_pruning(relevant, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        return node->transform_expressions_up_with_pruning(relevant, rule_id(),
            [&](const Expr &expression) -> std::optional<Expr> { return unwrap(expression); });
    });
}
} // namespace lemo::catalyst
