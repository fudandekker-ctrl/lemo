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
#include "cspark/catalyst/optimizer/eliminate_window_partitions.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
namespace cspark::catalyst {
namespace {
bool has_foldable(const Expression::Children &expressions) {
    return std::any_of(expressions.begin(), expressions.end(), [](const Expression::Ptr &e) { return e->foldable(); });
}
Expression::Children without_foldable(const Expression::Children &expressions) {
    Expression::Children result;
    for (const auto &expression : expressions) if (!expression->foldable()) result.push_back(expression);
    return result;
}
}
LogicalPlan::Ptr EliminateWindowPartitions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null EliminateWindowPartitions plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::WINDOW); },
        rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
        const auto window = CurrentAccess::get().cast<const Window>(node);
        if (!window || !has_foldable(window->partition_spec())) return {};
        Window::WindowExpressions expressions;
        for (const auto &expression : window->window_expressions()) {
            const auto rewritten = expression->transform_down_with_pruning(
                [](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::WINDOW_EXPRESSION); },
                unknown_rule_id, [](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
                const auto window_expression = CurrentAccess::get().cast<const WindowExpression>(node);
                if (!window_expression) return {};
                const auto spec = window_expression->window_spec();
                if (!has_foldable(spec->partition_spec().to_vector())) return {};
                auto replacement = CurrentOrigin::with_origin(spec->origin(), [&] {
                    return [&] { auto access = CurrentAccess::get(); return NodeFactory<WindowSpecDefinition>::make(access, without_foldable(spec->partition_spec().to_vector()),
                        spec->order_spec().to_vector(), spec->frame_specification(), spec->native_binding()); }();
                });
                replacement->copy_tags_from(*spec);
                return window_expression->with_new_children({window_expression->window_function(), replacement});
            });
            const auto named = CurrentAccess::get().cast<const NamedExpression>(rewritten);
            if (!named) throw std::logic_error("EliminateWindowPartitions must preserve named window output");
            expressions.push_back(named);
        }
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Window>::make(access, expressions, without_foldable(window->partition_spec()), window->order_spec(),
                                        window->child(), window->hint()); }();
    });
}
} // namespace cspark::catalyst
