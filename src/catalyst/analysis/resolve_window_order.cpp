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
#include "cspark/catalyst/analysis/resolve_window_order.hpp"
#include "cspark/catalyst/expressions/window_functions.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr ResolveWindowOrder::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null window order resolution plan");
    return plan->resolve_expressions_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::WINDOW_EXPRESSION); },
        rule_id(), [](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto window = CurrentAccess::get().cast<const WindowExpression>(expression);
            if (!window) return {};
            const auto spec = window->window_spec();
            if (CurrentAccess::get().cast<const WindowFunction>(window->window_function()) && spec->order_spec().empty()) {
                throw QueryCompilationErrors::window_function_with_window_frame_not_ordered_error(*window->window_function());
            }
            if (const auto rank = CurrentAccess::get().cast<const RankLike>(window->window_function()); rank && spec->resolved()) {
                Expression::Children order;
                for (const auto &item : spec->order_spec()) order.push_back(item->child());
                auto updated = CurrentAccess::get().cast<const Expression>(rank->with_order(order));
                if (!updated) throw std::logic_error("RankLike.with_order did not return an Expression");
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<WindowExpression>::make(access, updated, spec); }();
            }
            return {};
        });
}
} // namespace cspark::catalyst
