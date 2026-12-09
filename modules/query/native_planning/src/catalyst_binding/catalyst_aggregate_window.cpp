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
#include "lemo/native_planning/catalyst_aggregate_window.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_value_window.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include <duckdb/common/value_operations/value_operations.hpp>
#include <duckdb/common/types/interval.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/plan/native_aggregate.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include "lemo/catalyst/expressions/literal.hpp"
#include <limits>
#include <duckdb/planner/expression_iterator.hpp>
namespace lemo {
namespace c=catalyst;namespace d=duckdb;
std::optional<int64_t> native_row_window_offset(const c::Expression::Ptr &expression) {
    const auto literal=c::CurrentAccess::get().cast<const c::Literal>(expression);
    if(!literal || literal->value().IsNull() || literal->data_type()!=d::LogicalType::BIGINT)return {};
    const auto value=literal->value().GetValue<int64_t>();
    if(value<std::numeric_limits<int32_t>::min() || value>std::numeric_limits<int32_t>::max())return {};
    return value;
}
std::optional<bool> native_range_window_preceding(const c::Expression::Ptr &expression) {
    const auto literal=c::CurrentAccess::get().cast<const c::Literal>(expression);
    if(!literal || literal->value().IsNull())return {};
    if(literal->data_type()==d::LogicalType::INTERVAL) {
        const auto value=literal->value().GetValue<d::interval_t>();
        const bool negative=value.months<0 || value.days<0 || value.micros<0;
        const bool positive=value.months>0 || value.days>0 || value.micros>0;
        // Calendar months are not fixed days. A mixed-sign interval may
        // change direction with the actual date, so do not normalize it with
        // the 30-day comparison representation or invent a fixed EP bound.
        if(negative && positive)return {};
        return negative;
    }
    if(!literal->data_type().IsNumeric())return {};
    using P=d::PhysicalType;
    switch(literal->data_type().InternalType()) {
    case P::INT8:case P::INT16:case P::INT32:case P::INT64:case P::INT128:
    case P::UINT8:case P::UINT16:case P::UINT32:case P::UINT64:case P::UINT128:
    case P::FLOAT:case P::DOUBLE:
        return d::ValueOperations::LessThan(literal->value(),d::Value::Numeric(literal->data_type(),int64_t(0)));
    default:return {};
    }
}
bool native_basic_window_frame_supported(const c::SpecifiedWindowFrame &frame,bool has_order) {
    auto access=c::CurrentAccess::get();
    if(frame.frame_type()==c::RowFrame) {
        const auto lower=frame.lower(),upper=frame.upper();
        return (access.cast<const c::UnboundedPreceding>(lower) || access.cast<const c::CurrentRow>(lower) || native_row_window_offset(lower)) &&
            (access.cast<const c::UnboundedFollowing>(upper) || access.cast<const c::CurrentRow>(upper) || native_row_window_offset(upper));
    }
    return frame.frame_type()==c::RangeFrame &&
        (access.cast<const c::UnboundedPreceding>(frame.lower()) || (has_order &&
            (access.cast<const c::CurrentRow>(frame.lower()) || native_range_window_preceding(frame.lower())))) &&
        (access.cast<const c::UnboundedFollowing>(frame.upper()) || (has_order &&
            (access.cast<const c::CurrentRow>(frame.upper()) || native_range_window_preceding(frame.upper()))));
}
void apply_native_basic_window_frame(d::Connection &connection,d::BoundWindowExpression &window,const c::SpecifiedWindowFrame &frame) {
    if(!native_basic_window_frame_supported(frame,!window.OrderBy().empty()))
        throw std::invalid_argument("native Window requires its frozen ROWS or supported RANGE frame");
    switch (frame.exclusion()) {
    case c::WindowFrameExclusion::NoOthers: window.WindowExcludeMutable()=d::WindowExcludeMode::NO_OTHER; break;
    case c::WindowFrameExclusion::CurrentRow: window.WindowExcludeMutable()=d::WindowExcludeMode::CURRENT_ROW; break;
    case c::WindowFrameExclusion::Group: window.WindowExcludeMutable()=d::WindowExcludeMode::GROUP; break;
    case c::WindowFrameExclusion::Ties: window.WindowExcludeMutable()=d::WindowExcludeMode::TIES; break;
    }
    auto access=c::CurrentAccess::get();
    const auto bound=[&](const c::Expression::Ptr &expression,d::WindowBoundary &kind,d::unique_ptr<d::Expression> &offset) {
        offset.reset();
        if(access.cast<const c::UnboundedPreceding>(expression))kind=d::WindowBoundary::UNBOUNDED_PRECEDING;
        else if(access.cast<const c::UnboundedFollowing>(expression))kind=d::WindowBoundary::UNBOUNDED_FOLLOWING;
        else if(access.cast<const c::CurrentRow>(expression))kind=frame.frame_type()==c::RowFrame?
            d::WindowBoundary::CURRENT_ROW_ROWS:d::WindowBoundary::CURRENT_ROW_RANGE;
        else if(frame.frame_type()==c::RangeFrame) {
            const auto preceding=native_range_window_preceding(expression);
            if(!preceding || window.OrderBy().size()!=1)
                throw std::invalid_argument("native RANGE offset requires one actual ORDER and a frozen directional control");
            kind=*preceding?d::WindowBoundary::EXPR_PRECEDING_RANGE:d::WindowBoundary::EXPR_FOLLOWING_RANGE;
            const auto &order=window.OrderBy()[0];
            if(order.type!=d::OrderType::ASCENDING && order.type!=d::OrderType::DESCENDING)
                throw std::invalid_argument("native RANGE offset requires its resolved order direction");
            const auto literal=access.cast<const c::Literal>(expression);
            if(literal->data_type()==d::LogicalType::INTERVAL &&
                order.expression->GetReturnType()!=d::LogicalType::DATE &&
                order.expression->GetReturnType()!=d::LogicalType::TIMESTAMP)
                throw std::invalid_argument("native interval RANGE requires DATE or TIMESTAMP order with its fixed intrinsic arithmetic");
            d::vector<d::unique_ptr<d::Expression>> arguments;
            arguments.push_back(order.expression->Copy());
            arguments.push_back(d::make_uniq<d::BoundConstantExpression>(literal->value()));
            // Use the signed control directly: ascending adds it, descending
            // subtracts it. Avoid negating MIN_VALUE, rounding decimals, or flattening
            // calendar months/days into a fixed duration.
            offset=bind_native_binary_intrinsic(connection,order.type==d::OrderType::ASCENDING?
                c::BinaryArithmeticKind::Add:c::BinaryArithmeticKind::Subtract,std::move(arguments));
        } else {
            const auto value=native_row_window_offset(expression);
            if(!value)throw std::invalid_argument("native ROWS boundary is not a frozen source INTEGER offset");
            kind=*value<0?d::WindowBoundary::EXPR_PRECEDING_ROWS:d::WindowBoundary::EXPR_FOLLOWING_ROWS;
            offset=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(*value<0?-*value:*value));
        }
    };
    bound(frame.lower(),window.WindowStartMutable(),window.StartExprMutable());
    bound(frame.upper(),window.WindowEndMutable(),window.EndExprMutable());
    if(frame.frame_type()==c::RangeFrame && (window.StartExpr() || window.EndExpr())) {
        // Follow the native binder's common endpoint/order type. Widening the
        // actual ORDER must preserve its original peer/equality domain.
        connection.context->RunFunctionInTransaction([&] {
            auto &order=window.OrderByMutable()[0].expression;
            const auto original=order->GetReturnType();auto common=original;
            if(window.StartExpr())common=d::LogicalType::MaxLogicalType(*connection.context,common,window.StartExpr()->GetReturnType());
            if(window.EndExpr())common=d::LogicalType::MaxLogicalType(*connection.context,common,window.EndExpr()->GetReturnType());
            if(common!=original && !d::BoundCastExpression::CastIsInvertible(original,common))
                throw std::invalid_argument("native RANGE endpoint coercion would change the actual ORDER peer domain");
            auto &casts=d::CastFunctionSet::Get(*connection.context);
            const auto cast=[&](d::unique_ptr<d::Expression> &value) {
                if(!value)return;
                if(casts.CanOverrideDefaultCast(value->GetReturnType(),common))
                    throw std::invalid_argument("native RANGE endpoint uses an overridden cast");
                value=d::BoundCastExpression::AddCastToType(*connection.context,std::move(value),common);
                d::ExpressionIterator::EnumerateExpression(value,[&](d::Expression &part) {
                    if(!d::BoundCastExpression::IsCast(part))return;
                    const auto &call=part.Cast<d::BoundFunctionExpression>();
                    if(!d::BoundCastExpression::HasValidBindData(call) || d::BoundCastExpression::IsTryCast(call) ||
                        casts.CanOverrideDefaultCast(d::BoundCastExpression::Child(call).GetReturnType(),call.GetReturnType()))
                        throw std::invalid_argument("native RANGE arithmetic requires qualified native casts");
                });
            };
            cast(order);cast(window.StartExprMutable());cast(window.EndExprMutable());
        });
    }
}
void validate_native_basic_window_frames(
        const std::vector<execution::PlanningBorrow<const c::NamedExpression>> &windows) {
    auto access=c::CurrentAccess::get();c::PlanningBorrow<const c::WindowFrame> common;
    for(auto named:windows) {
        const auto alias=access.cast<const c::Alias>(named);
        const auto expression=alias?access.cast<const c::WindowExpression>(alias->child()):c::PlanningBorrow<const c::WindowExpression>{};
        if(!expression)throw std::invalid_argument("native Window requires named WindowExpressions");
        const auto frame=expression->window_spec()->frame_specification();
        if(common && !common->fast_equals(*frame))throw std::invalid_argument("native Window requires one common actual frame");
        common=frame;
    }
}
c::PlanningBorrow<const c::NativeAggregateFunction> qualify_native_basic_window_aggregate(
        const c::AggregateExpression &aggregate) {
    auto access=c::CurrentAccess::get();
    const auto function=access.cast<const c::NativeAggregateFunction>(aggregate.aggregate_function());
    if(aggregate.mode()!=c::AggregateMode::Complete || aggregate.is_distinct() ||
        !function || !function->binding_matches_input())throw std::invalid_argument("native Window requires a complete bound ordinary aggregate");
    const auto name=function->definition()->name();
    if (const auto filter = aggregate.filter()) {
        if (!(*filter)->data_type().EqualsIncludingCollation(d::LogicalType::BOOLEAN) ||
            name == "last" || native_tuple_count(*function))
            throw std::invalid_argument("native Window FILTER requires a BOOLEAN predicate on a qualified ordinary aggregate");
    }
    // Admit the same aggregate names/arity that the real Task consumer can
    // restore, including paired statistics. Private binding authentication and
    // native argument/result typing remain mandatory below; a name alone does
    // not qualify a callable or add another aggregate implementation.
    if(native_tuple_count(*function))native_window_contract("count_star",0,false);
    else if(name=="first" || name=="any_value" || name=="last")
        native_window_contract(name,function->children().size(),false);
    else native_aggregate_contract(name,function->children().size(),false);
    return function;
}
d::unique_ptr<d::BoundWindowExpression> compile_native_basic_window_expression(d::Connection &connection,
        const c::WindowExpression &expression,const c::AttributeSeq &input,
        const std::vector<d::unique_ptr<d::Expression>> *prepared_arguments) {
    auto access=c::CurrentAccess::get();
    if(access.cast<const c::RankingWindowFunction>(expression.window_function()))
        return compile_native_ranking_window_expression(connection,expression,input);
    if(access.cast<const c::LeadLag>(expression.window_function()))
        return compile_native_lead_lag_kernel(connection,expression,input);
    if(access.cast<const c::NthValue>(expression.window_function()))
        return compile_native_nth_value_window_expression(connection,expression,input);
    const auto aggregate=access.cast<const c::AggregateExpression>(expression.window_function());
    if(!aggregate)throw std::invalid_argument("native Window requires bound ranking or ordinary aggregate");
    const auto function=qualify_native_basic_window_aggregate(*aggregate);
    const auto spec=expression.window_spec();
    const auto frame=access.cast<const c::SpecifiedWindowFrame>(spec->frame_specification());
    if(!spec->resolved() || !frame || !native_basic_window_frame_supported(*frame,!spec->order_spec().empty()))
        throw std::invalid_argument("native aggregate Window requires its analyzed native frame");
    const bool last=function->definition()->name()=="last";
    const auto last_policy=last?native_last_ignore_nulls(connection,*function):std::optional<bool>{};
    if(last && !last_policy)throw std::invalid_argument("native Window Last requires its fixed builtin definition and NULL policy");
    const bool tuple_count=native_tuple_count(*function);
    auto bound=restore_native_aggregate_function(connection,*function,false);
    CatalystExpressionCompiler compiler(connection,input);
    std::vector<d::unique_ptr<d::Expression>> arguments;
    if(prepared_arguments) {
        if(!tuple_count || prepared_arguments->size()!=function->children().size())
            throw std::invalid_argument("native Window prepared argument layout differs from its tuple Count");
        for(size_t i=0;i<prepared_arguments->size();++i) {
            const auto &argument=(*prepared_arguments)[i];
            if(!argument || argument->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
                !argument->GetReturnType().EqualsIncludingCollation(function->children()[i]->data_type()))
                throw std::invalid_argument("native Window tuple Count requires its exact prepared column slots");
            arguments.push_back(argument->Copy());
        }
    } else for(auto child:function->children())arguments.push_back(compiler.compile(child));
    d::unique_ptr<d::Expression> root=std::move(bound);
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(root,[&](auto &reference,auto &value) {
        if(reference.Index()>=arguments.size() || !reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))
            throw std::invalid_argument("native Window aggregate argument slot/type changed");
        value=arguments[reference.Index()]->Copy();
    });
    auto &call=root->Cast<d::BoundAggregateExpression>();
    if((call.GetFilter() && !last_policy && !tuple_count) || call.IsDistinct() || call.GetOrderBys())
        throw std::invalid_argument("native Window aggregate has an unsupported intrinsic modifier");
    // The intrinsic aggregate FILTER is a binding/state description only.
    // LastValue owns the row-local NULL policy and reads the input once, even
    // when that input is volatile or can fail; do not copy the FILTER into
    // the Window or evaluate the argument again for a null test.
    auto result=last_policy?bind_native_last_value_window(connection,call.GetReturnType(),*last_policy):
        d::make_uniq<d::BoundWindowExpression>(call.GetReturnType(),d::make_uniq<d::BoundAggregateFunction>(call.Function()),
            nullptr,std::move(call.BindInfoMutable()));
    result->GetChildrenMutable()=std::move(call.GetChildrenMutable());
    if(tuple_count)result->FilterMutable()=std::move(call.GetFilterMutable());
    if (const auto filter = aggregate->filter())
        result->FilterMutable() = compiler.compile(*filter);
    for(auto partition:spec->partition_spec()) {
        auto key=prepare_native_grouping_key(connection,compiler.compile(partition));result->PartitionsMutable().push_back(std::move(key.key));
    }
    for(auto order:spec->order_spec())result->OrderByMutable().push_back(compiler.compile_order(*order));
    apply_native_basic_window_frame(connection,*result,*frame);
    if(!result->GetReturnType().EqualsIncludingCollation(expression.data_type()) || expression.nullable()!=function->nullable())
        throw std::invalid_argument("native Window aggregate output type/nullability changed");
    return result;
}
}
