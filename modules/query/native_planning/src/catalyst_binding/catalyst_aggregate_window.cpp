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
#include "lemo/plan/native_aggregate.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
namespace lemo {
namespace c=catalyst;namespace d=duckdb;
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
    if(aggregate.mode()!=c::AggregateMode::Complete || aggregate.is_distinct() || aggregate.filter() ||
        !function || !function->binding_matches_input())throw std::invalid_argument("native Window requires a complete bound ordinary aggregate");
    const auto name=function->definition()->name();
    // Admit the same aggregate names/arity that the real Task consumer can
    // restore, including paired statistics. Private binding authentication and
    // native argument/result typing remain mandatory below; a name alone does
    // not qualify a callable or add another aggregate implementation.
    if(name=="first" || name=="any_value")
        native_window_contract(name,function->children().size(),false);
    else native_aggregate_contract(name,function->children().size(),false);
    return function;
}
d::unique_ptr<d::BoundWindowExpression> compile_native_basic_window_expression(d::Connection &connection,
        const c::WindowExpression &expression,const c::AttributeSeq &input) {
    auto access=c::CurrentAccess::get();
    if(access.cast<const c::RankingWindowFunction>(expression.window_function()))
        return compile_native_ranking_window_expression(connection,expression,input);
    if(access.cast<const c::NthValue>(expression.window_function()))
        return compile_native_nth_value_window_expression(connection,expression,input);
    const auto aggregate=access.cast<const c::AggregateExpression>(expression.window_function());
    if(!aggregate)throw std::invalid_argument("native Window requires bound ranking or ordinary aggregate");
    const auto function=qualify_native_basic_window_aggregate(*aggregate);
    const auto spec=expression.window_spec();
    const auto frame=access.cast<const c::SpecifiedWindowFrame>(spec->frame_specification());
    const bool whole=frame && frame->frame_type()==c::RowFrame && access.cast<const c::UnboundedPreceding>(frame->lower()) &&
        access.cast<const c::UnboundedFollowing>(frame->upper());
    const bool prefix=frame && (frame->frame_type()==c::RowFrame || frame->frame_type()==c::RangeFrame) &&
        access.cast<const c::UnboundedPreceding>(frame->lower()) && access.cast<const c::CurrentRow>(frame->upper()) && !spec->order_spec().empty();
    if(!spec->resolved() || (!whole && !prefix))throw std::invalid_argument("native aggregate Window requires whole-partition or ordered prefix frame");
    auto bound=restore_native_aggregate_function(connection,*function,false);
    CatalystExpressionCompiler compiler(connection,input);
    std::vector<d::unique_ptr<d::Expression>> arguments;
    for(auto child:function->children())arguments.push_back(compiler.compile(child));
    d::unique_ptr<d::Expression> root=std::move(bound);
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(root,[&](auto &reference,auto &value) {
        if(reference.Index()>=arguments.size() || !reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))
            throw std::invalid_argument("native Window aggregate argument slot/type changed");
        value=arguments[reference.Index()]->Copy();
    });
    auto &call=root->Cast<d::BoundAggregateExpression>();
    if(call.GetFilter() || call.IsDistinct() || call.GetOrderBys())
        throw std::invalid_argument("native Window aggregate has an unsupported intrinsic modifier");
    auto result=d::make_uniq<d::BoundWindowExpression>(call.GetReturnType(),d::make_uniq<d::BoundAggregateFunction>(call.Function()),
        nullptr,std::move(call.BindInfoMutable()));
    result->GetChildrenMutable()=std::move(call.GetChildrenMutable());
    for(auto partition:spec->partition_spec()) {
        auto key=prepare_native_grouping_key(connection,compiler.compile(partition));result->PartitionsMutable().push_back(std::move(key.key));
    }
    for(auto order:spec->order_spec())result->OrderByMutable().push_back(compiler.compile_order(*order));
    result->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;
    result->WindowEndMutable()=whole?d::WindowBoundary::UNBOUNDED_FOLLOWING:
        frame->frame_type()==c::RangeFrame?d::WindowBoundary::CURRENT_ROW_RANGE:d::WindowBoundary::CURRENT_ROW_ROWS;
    if(!result->GetReturnType().EqualsIncludingCollation(expression.data_type()) || expression.nullable()!=function->nullable())
        throw std::invalid_argument("native Window aggregate output type/nullability changed");
    return result;
}
}
