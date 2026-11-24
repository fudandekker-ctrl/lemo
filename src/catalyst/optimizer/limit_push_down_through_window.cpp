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
#include "cspark/catalyst/optimizer/limit_push_down_through_window.hpp"
#include "cspark/catalyst/expressions/ranking_window_functions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
namespace cspark::catalyst {
bool LimitPushDownThroughWindow::supports_pushdown(const Window::WindowExpressions &expressions) {
    return std::all_of(expressions.begin(),expressions.end(),[](const auto &named) {
        const auto *alias=dynamic_cast<const Alias *>(named.get());
        if (!alias) return false;
        const auto *window=dynamic_cast<const WindowExpression *>(alias->child().get());
        if (!window) return false;
        const auto &function=window->window_function();
        if (!dynamic_cast<const Rank *>(function.get()) && !dynamic_cast<const DenseRank *>(function.get()) &&
            !dynamic_cast<const RowNumber *>(function.get())) return false;
        const auto spec=window->window_spec();
        const auto *frame=dynamic_cast<const SpecifiedWindowFrame *>(spec->frame_specification().get());
        return spec->partition_spec().empty() && frame && frame->frame_type()==RowFrame &&
            dynamic_cast<const UnboundedPreceding *>(frame->lower().get()) && dynamic_cast<const CurrentRow *>(frame->upper().get());
    });
}
LogicalPlan::Ptr LimitPushDownThroughWindow::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null LimitPushDownThroughWindow plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_all_patterns({TreePattern::WINDOW,TreePattern::LIMIT});
    },rule_id(),[&](const Ptr &node)->std::optional<Ptr> {
        const auto *limit=dynamic_cast<const LocalLimit *>(node.get());
        if (!limit) return {};
        const auto count=IntegerLiteral::unapply(*limit->limit_expr());
        if (!count) return {};
        const auto *project=dynamic_cast<const Project *>(limit->child().get());
        const auto *window=dynamic_cast<const Window *>((project?project->child():limit->child()).get());
        if (!window || !window->partition_spec().empty() || !supports_pushdown(window->window_expressions())) return {};
        const auto maximum=window->child()->max_rows();
        if ((maximum && *maximum<=*count) || *count>=threshold_value()) return {};
        auto sorted=std::make_shared<Sort>(window->order_spec(),true,window->child());
        auto bounded=Limit::apply(limit->limit_expr(),sorted);
        auto rewritten=std::make_shared<Window>(window->window_expressions(),window->partition_spec(),window->order_spec(),bounded,window->hint());
        if (project) return std::make_shared<Project>(project->project_list(),rewritten,project->projection_options());
        return rewritten;
    });
}
} // namespace cspark::catalyst
