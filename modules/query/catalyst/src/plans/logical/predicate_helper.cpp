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
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/list_query.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/native_scalar_udf.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"

namespace lemo::catalyst {
bool PredicateHelper::can_evaluate_within_join(const Expression::Ptr &expression) {
    if (!expression->deterministic()) return false;
    if (CurrentAccess::get().cast<const ListQuery>(expression) || CurrentAccess::get().cast<const Exists>(expression)) return false;
    if (CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(expression)) return expression->children().empty();
    if (CurrentAccess::get().cast<const AttributeReference>(expression)) return true;
    // Fixed source defers NativeScalarUDF placement to its extraction rules. Native
    // ApplyFunctionExpression retains its ordinary recursive child checks.
    if (CurrentAccess::get().cast<const NativeScalarUDF>(expression)) return true;
    if (dynamic_cast<const detail::UnevaluableMarker *>(&*expression)) return false;
    for (const auto &child : expression->children()) if (!can_evaluate_within_join(child)) return false;
    return true;
}
// predicates.scala:117-150. Keep output identity and first-success traversal,
// including Aggregate alias substitution and Union's ordinal mapping.
std::optional<std::pair<Expression::Ptr,PlanningBorrow<const LogicalPlan>>>
PredicateHelper::find_expression_and_track_lineage_down(const Expression::Ptr &expression,PlanningBorrow<const LogicalPlan> plan) {
    if (expression->references().empty()) return {};
    auto access = CurrentAccess::get();
    if (auto project = access.cast<const Project>(plan))
        return find_expression_and_track_lineage_down(replace_alias(expression,get_alias_map(*project)),project->child());
    if (auto aggregate = access.cast<const Aggregate>(plan))
        return find_expression_and_track_lineage_down(replace_alias(expression,get_alias_map(*aggregate)),aggregate->child());
    if (access.cast<const LeafNode>(plan) && expression->references().subset_of(plan->output_set()))
        return std::make_pair(expression,plan);
    if (auto node = access.cast<const Union>(plan)) {
        const auto output = node->output();
        for (size_t i=0;i<output.size();++i) if (output[i]->semantic_equals(*expression)) {
            for (auto child : node->children()) {
                const auto found = find_expression_and_track_lineage_down(child->output().at(i),child);
                if (found) return found;
            }
            break;
        }
        return {};
    }
    for (auto child : plan->children()) if (expression->references().subset_of(child->output_set())) {
        const auto found = find_expression_and_track_lineage_down(expression,child);
        if (found) return found;
    }
    return {};
}
} // namespace lemo::catalyst
