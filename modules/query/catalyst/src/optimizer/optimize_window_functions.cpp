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
// Fixed Spark 4.0.1 OptimizeWindowFunctions; native First identity is certified by its owner.
#include "lemo/catalyst/optimizer/optimize_window_functions.hpp"
namespace lemo::catalyst {
LogicalPlan::Ptr OptimizeWindowFunctions::apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null OptimizeWindowFunctions plan");
    return plan->resolve_expressions_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::WINDOW_EXPRESSION);},rule_id(),
        [&](const Expression::Ptr &expression)->std::optional<Expression::Ptr>{
        const auto *window=dynamic_cast<const WindowExpression *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());if(!window)return {};
        const auto *aggregate=dynamic_cast<const AggregateExpression *>([&] { const auto planning_checked_borrow = window->window_function(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());if(!aggregate)return {};
        const auto spec=window->window_spec();const auto *frame=dynamic_cast<const SpecifiedWindowFrame *>([&] { const auto planning_checked_borrow = spec->frame_specification(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if(spec->order_spec().empty() || !frame || frame->exclusion()!=WindowFrameExclusion::NoOthers || !(frame->frame_type()==RowFrame) || !dynamic_cast<const UnboundedPreceding *>([&] { const auto planning_checked_borrow = frame->lower(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
            (!dynamic_cast<const UnboundedFollowing *>([&] { const auto planning_checked_borrow = frame->upper(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())&&!dynamic_cast<const CurrentRow *>([&] { const auto planning_checked_borrow = frame->upper(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())))return {};
        const auto ignore_nulls=backend()->first_ignore_nulls(*aggregate->aggregate_function());if(!ignore_nulls)return {};
        const auto &children=aggregate->aggregate_function()->children();if(children.size()!=1)throw std::logic_error("qualified First must have one input");
        auto nth=backend()->bind_nth_value([&] { auto access = CurrentAccess::get(); return NodeFactory<NthValue>::make(access, children[0],[&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(1)); }(),*ignore_nulls); }());
        if(!nth || !nth->resolved() || nth->ignore_nulls()!=*ignore_nulls || !nth->input()->fast_equals(*children[0]) || IntegerLiteral::unapply(*nth->offset())!=1)
            throw std::logic_error("native NthValue binding changed the source rewrite");
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<WindowExpression>::make(access, std::move(nth),spec); }();
    });
}
} // namespace lemo::catalyst
