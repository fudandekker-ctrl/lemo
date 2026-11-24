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
#include "cspark/catalyst/optimizer/pull_out_nested_data_outer_ref_expressions.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/util/pretty_expression.hpp"
#include <unordered_map>
namespace cspark::catalyst {
LogicalPlan::Ptr PullOutNestedDataOuterRefExpressions::rewrite(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("PullOutNestedDataOuterRefExpressions: null plan");
    const auto relevant = [](const TreePatternBits &bits) {
        return bits.contains_all_patterns({TreePattern::PLAN_EXPRESSION, TreePattern::OUTER_REFERENCE, TreePattern::EXTRACT_VALUE});
    };
    auto projection = projection_value();
    projection.empty_to_null_ordering_compatible = false;
    return plan->transform_up_with_pruning(relevant, unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
        if (!CurrentAccess::get().cast<const UnaryNode>(node)) return {};
        std::unordered_map<Expression::Ptr, PlanningBorrow<const Alias>, ExpressionHash, StructuralExpressionEquals> projected;
        const auto rewritten = node->transform_expressions_with_pruning(relevant, unknown_rule_id,
            [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
                // Intrinsic source pattern classifies the DPP skip; do not
                // inspect names or enter its held plan as an ordinary subquery.
                if (expression->has_own_pattern(TreePattern::DYNAMIC_PRUNING_SUBQUERY)) return expression;
                const auto subquery = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(expression);
                if (!subquery) return {};
                auto inner = subquery->plan()->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
                    return bits.contains_all_patterns({TreePattern::OUTER_REFERENCE, TreePattern::EXTRACT_VALUE});
                }, unknown_rule_id, [&](const Expression::Ptr &candidate) -> std::optional<Expression::Ptr> {
                    const auto lookup = CurrentAccess::get().cast<const GetMapValue>(candidate);
                    if (!lookup || !CurrentAccess::get().cast<const OuterReference>(lookup->child()) || !candidate->references().empty()) return {};
                    auto key = candidate->canonicalized();
                    auto found = projected.find(key);
                    if (found == projected.end()) {
                        auto value = SubExprUtils::strip_outer_reference(*candidate);
                        found = projected.emplace(std::move(key), [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, value, to_pretty_sql(value)); }()).first;
                    }
                    return [&] { auto access = CurrentAccess::get(); return NodeFactory<OuterReference>::make(access, found->second->to_attribute()); }();
                });
                auto replaced = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(subquery->with_new_plan(inner));
                return replaced->with_new_outer_attrs(SubExprUtils::get_outer_references(*inner));
            });
        if (projected.empty()) return {};
        auto list = rewritten->children()[0]->output();
        Project::ProjectList lower(list.begin(), list.end());
        for (const auto &entry : projected) lower.push_back(entry.second);
        const auto original_output = node->output();
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(original_output.begin(), original_output.end()),
            rewritten->with_new_children({[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(lower), rewritten->children()[0], projection); }()}), projection); }();
    });
}
LogicalPlan::Ptr PullOutNestedDataOuterRefExpressions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("PullOutNestedDataOuterRefExpressions: null plan");
    return enabled_value() ? rewrite(plan) : plan;
}
} // namespace cspark::catalyst
