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
#include "cspark/catalyst/analysis/windows_substitution.hpp"
#include "cspark/catalyst/plans/logical/with_window_definition.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr WindowsSubstitution::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null WindowsSubstitution plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_any_pattern({TreePattern::WITH_WINDOW_DEFINITION, TreePattern::UNRESOLVED_WINDOW_EXPRESSION});
    }, rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
        const auto with = CurrentAccess::get().cast<const WithWindowDefinition>(node);
        if (!with) return {};
        const Expression::Rule resolve = [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto window = CurrentAccess::get().cast<const UnresolvedWindowExpression>(expression);
            if (!window) return {};
            const auto definitions = with->window_definitions();
            const auto found = definitions.find(window->window_spec().name);
            if (found == definitions.end())
                throw QueryCompilationErrors::window_specification_not_defined_error(window->window_spec().name);
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<WindowExpression>::make(access, window->child(), found->second); }();
        };
        return with->for_pipe_sql() ? with->child()->transform_expressions(resolve) : with->child()->resolve_expressions(resolve);
    });
}
} // namespace cspark::catalyst
