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
#include "cspark/catalyst/analysis/resolve_window_frame.hpp"
#include "cspark/catalyst/expressions/window_functions.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
namespace cspark::catalyst {
namespace {
bool same_required_frame(const std::shared_ptr<const WindowFrame> &left, const std::shared_ptr<const WindowFrame> &right) {
    const auto a = std::dynamic_pointer_cast<const SpecifiedWindowFrame>(left);
    const auto b = std::dynamic_pointer_cast<const SpecifiedWindowFrame>(right);
    if (a && b) {
        // Native comparison facts have no Spark field; frame identity is its type and boundaries.
        return a->frame_type() == b->frame_type() && a->lower()->fast_equals(*b->lower()) && a->upper()->fast_equals(*b->upper());
    }
    return left->fast_equals(*right);
}
}
LogicalPlan::Ptr ResolveWindowFrame::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null window frame resolution plan");
    return plan->resolve_expressions_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::WINDOW_EXPRESSION); },
        rule_id(), [](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto window = std::dynamic_pointer_cast<const WindowExpression>(expression);
            if (!window) return {};
            const auto spec = window->window_spec();
            const auto specified = std::dynamic_pointer_cast<const SpecifiedWindowFrame>(spec->frame_specification());
            const auto function = std::dynamic_pointer_cast<const WindowFunction>(window->window_function());
            if (function) {
                const auto required = function->frame();
                if (!required) throw std::logic_error("window function returned null required frame");
                if (specified && !same_required_frame(required, specified)) {
                    if (std::dynamic_pointer_cast<const FrameLessOffsetWindowFunction>(window->window_function())) {
                        throw QueryCompilationErrors::cannot_specify_window_frame_error(window->window_function()->pretty_name());
                    }
                    if (!std::dynamic_pointer_cast<const UnspecifiedFrame>(required)) {
                        throw QueryCompilationErrors::window_frame_not_match_required_frame_error(*specified, *required);
                    }
                }
                if (std::dynamic_pointer_cast<const UnspecifiedFrame>(spec->frame_specification()) &&
                    !std::dynamic_pointer_cast<const UnspecifiedFrame>(required)) {
                    auto updated = std::make_shared<WindowSpecDefinition>(spec->partition_spec(), spec->order_spec(), required, spec->native_binding());
                    return std::make_shared<WindowExpression>(window->window_function(), updated);
                }
            }
            if (std::dynamic_pointer_cast<const UnspecifiedFrame>(spec->frame_specification()) && window->window_function()->resolved()) {
                std::shared_ptr<const WindowFrame> frame;
                if (!spec->order_spec().empty()) frame = std::make_shared<SpecifiedWindowFrame>(RangeFrame,
                    std::make_shared<UnboundedPreceding>(), std::make_shared<CurrentRow>());
                else frame = std::make_shared<SpecifiedWindowFrame>(RowFrame,
                    std::make_shared<UnboundedPreceding>(), std::make_shared<UnboundedFollowing>());
                auto updated = std::make_shared<WindowSpecDefinition>(spec->partition_spec(), spec->order_spec(), frame, spec->native_binding());
                return std::make_shared<WindowExpression>(window->window_function(), updated);
            }
            return {};
        });
}
} // namespace cspark::catalyst
