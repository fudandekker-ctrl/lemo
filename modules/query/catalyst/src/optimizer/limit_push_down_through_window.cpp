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
#include "lemo/catalyst/optimizer/limit_push_down_through_window.hpp"
#include "lemo/catalyst/expressions/ranking_window_functions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
namespace lemo::catalyst {
bool LimitPushDownThroughWindow::supports_pushdown(const Window::WindowExpressions &expressions) {
    return std::all_of(expressions.begin(),expressions.end(),[](const auto &named) {
        const auto *alias=dynamic_cast<const Alias *>([&] { const auto planning_checked_borrow = named; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!alias) return false;
        const auto *window=dynamic_cast<const WindowExpression *>([&] { const auto planning_checked_borrow = alias->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!window) return false;
        const auto &function=window->window_function();
        if (!dynamic_cast<const Rank *>([&] { const auto planning_checked_borrow = function; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !dynamic_cast<const DenseRank *>([&] { const auto planning_checked_borrow = function; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) &&
            !dynamic_cast<const RowNumber *>([&] { const auto planning_checked_borrow = function; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return false;
        const auto spec=window->window_spec();
        const auto *frame=dynamic_cast<const SpecifiedWindowFrame *>([&] { const auto planning_checked_borrow = spec->frame_specification(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        return spec->partition_spec().empty() && frame && frame->exclusion()==WindowFrameExclusion::NoOthers && frame->frame_type()==RowFrame &&
            dynamic_cast<const UnboundedPreceding *>([&] { const auto planning_checked_borrow = frame->lower(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && dynamic_cast<const CurrentRow *>([&] { const auto planning_checked_borrow = frame->upper(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    });
}
LogicalPlan::Ptr LimitPushDownThroughWindow::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null LimitPushDownThroughWindow plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_all_patterns({TreePattern::WINDOW,TreePattern::LIMIT});
    },rule_id(),[&](const Ptr &node)->std::optional<Ptr> {
        const auto *limit=dynamic_cast<const LocalLimit *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!limit) return {};
        const auto count=IntegerLiteral::unapply(*limit->limit_expr());
        if (!count) return {};
        const auto *project=dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = limit->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        const auto window = CurrentAccess::get().cast<const Window>(project ? project->child() : limit->child());
        if (!window || !window->partition_spec().empty() || !supports_pushdown(window->window_expressions())) return {};
        const auto maximum=window->child()->max_rows();
        if ((maximum && *maximum<=*count) || *count>=threshold_value()) return {};
        auto sorted=[&] { auto access = CurrentAccess::get(); return NodeFactory<Sort>::make(access, window->order_spec(),true,window->child()); }();
        auto bounded=Limit::apply(limit->limit_expr(),sorted);
        auto rewritten=[&] { auto access = CurrentAccess::get(); return NodeFactory<Window>::make(access, window->window_expressions(),window->partition_spec(),window->order_spec(),bounded,window->hint()); }();
        if (project) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, project->project_list().to_vector(),rewritten,project->projection_options()); }();
        return rewritten;
    });
}
} // namespace lemo::catalyst
