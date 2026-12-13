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
#include "lemo/catalyst/analysis/resolve_window_frame.hpp"
#include "lemo/catalyst/expressions/ranking_window_functions.hpp"
#include "lemo/catalyst/expressions/window_functions.hpp"
#include "lemo/catalyst/errors/query_compilation_errors.hpp"
namespace lemo::catalyst {
namespace {
bool same_required_frame(const PlanningBorrow<const WindowFrame> &left, const PlanningBorrow<const WindowFrame> &right) {
    const auto a = CurrentAccess::get().cast<const SpecifiedWindowFrame>(left);
    const auto b = CurrentAccess::get().cast<const SpecifiedWindowFrame>(right);
    if (a && b) {
        // Native comparison facts are preparation evidence; exclusion is frame semantics.
        return a->exclusion() == b->exclusion() && a->frame_type() == b->frame_type() && a->lower()->fast_equals(*b->lower()) && a->upper()->fast_equals(*b->upper());
    }
    return left->fast_equals(*right);
}
}
LogicalPlan::Ptr ResolveWindowFrame::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null window frame resolution plan");
    return plan->resolve_expressions_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::WINDOW_EXPRESSION); },
        rule_id(), [](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto window = CurrentAccess::get().cast<const WindowExpression>(expression);
            if (!window) return {};
            const auto spec = window->window_spec();
            const auto specified = CurrentAccess::get().cast<const SpecifiedWindowFrame>(spec->frame_specification());
            const auto function = CurrentAccess::get().cast<const WindowFunction>(window->window_function());
            if (function) {
                const auto required = function->frame();
                if (!required) throw std::logic_error("window function returned null required frame");
                const auto ranking = CurrentAccess::get().cast<const RankingWindowFunction>(function);
                const bool native_rank_frame = specified && ranking && ranking->binding_matches_input() &&
                    specified->native_rows_allow_empty() && ranking->accepts_frame(*specified);
                if (specified && !native_rank_frame && !same_required_frame(required, specified)) {
                    if (CurrentAccess::get().cast<const FrameLessOffsetWindowFunction>(window->window_function())) {
                        throw QueryCompilationErrors::cannot_specify_window_frame_error(window->window_function()->pretty_name());
                    }
                    if (!CurrentAccess::get().cast<const UnspecifiedFrame>(required)) {
                        throw QueryCompilationErrors::window_frame_not_match_required_frame_error(*specified, *required);
                    }
                }
                if (CurrentAccess::get().cast<const UnspecifiedFrame>(spec->frame_specification()) &&
                    !CurrentAccess::get().cast<const UnspecifiedFrame>(required)) {
                    auto updated = [&] { auto access = CurrentAccess::get(); return NodeFactory<WindowSpecDefinition>::make(access, spec->partition_spec().to_vector(), spec->order_spec().to_vector(), required, spec->native_binding()); }();
                    return [&] { auto access = CurrentAccess::get(); return NodeFactory<WindowExpression>::make(access, window->window_function(), updated); }();
                }
            }
            if (CurrentAccess::get().cast<const UnspecifiedFrame>(spec->frame_specification()) && window->window_function()->resolved()) {
                PlanningBorrow<const WindowFrame> frame;
                if (!spec->order_spec().empty()) frame = [&] { auto access = CurrentAccess::get(); return NodeFactory<SpecifiedWindowFrame>::make(access, RangeFrame,
                    [&] { auto access = CurrentAccess::get(); return NodeFactory<UnboundedPreceding>::make(access); }(), [&] { auto access = CurrentAccess::get(); return NodeFactory<CurrentRow>::make(access); }()); }();
                else frame = [&] { auto access = CurrentAccess::get(); return NodeFactory<SpecifiedWindowFrame>::make(access, RowFrame,
                    [&] { auto access = CurrentAccess::get(); return NodeFactory<UnboundedPreceding>::make(access); }(), [&] { auto access = CurrentAccess::get(); return NodeFactory<UnboundedFollowing>::make(access); }()); }();
                auto updated = [&] { auto access = CurrentAccess::get(); return NodeFactory<WindowSpecDefinition>::make(access, spec->partition_spec().to_vector(), spec->order_spec().to_vector(), frame, spec->native_binding()); }();
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<WindowExpression>::make(access, window->window_function(), updated); }();
            }
            return {};
        });
}
} // namespace lemo::catalyst
