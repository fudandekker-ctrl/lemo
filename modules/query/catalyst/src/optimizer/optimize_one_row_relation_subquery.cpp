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
#include "lemo/catalyst/optimizer/optimize_one_row_relation_subquery.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
namespace lemo::catalyst {
namespace {
Project::ProjectList strip(const Project::ProjectList &list) {
    Project::ProjectList result;
    for (const auto &expression : list) {
        auto named = CurrentAccess::get().cast<const NamedExpression>(SubExprUtils::strip_outer_reference(*expression));
        if (!named) throw std::logic_error("one-row projection lost NamedExpression");
        result.push_back(std::move(named));
    }
    return result;
}
LogicalPlan::Ptr move_generator(const Generate &generator, const LogicalPlan::Ptr &left) {
    const auto stripped = generator.transform_expressions([](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (const auto outer = CurrentAccess::get().cast<const OuterReference>(expression)) return outer->expression();
        return {};
    });
    return stripped->with_new_children({left});
}
}
PlanningBorrow<const UnaryNode> OptimizeOneRowRelationSubquery::OneRowSubquery::unapply(
    const Ptr &plan, const OptimizeOneRowRelationSubqueryOptions &options) {
    auto collapsed = [&] { auto access = CurrentAccess::get(); return NodeFactory<CollapseProject>::make(access, options.collapse_project); }()->apply([&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateSubqueryAliases>::make(access); }()->apply(plan), options.always_inline);
    if (const auto project = CurrentAccess::get().cast<const Project>(collapsed)) {
        if (CurrentAccess::get().cast<const OneRowRelation>(project->child())) return project;
        if (const auto generate = CurrentAccess::get().cast<const Generate>(project->child()))
            if (CurrentAccess::get().cast<const OneRowRelation>(generate->child())) return project;
    }
    if (const auto generate = CurrentAccess::get().cast<const Generate>(collapsed))
        if (CurrentAccess::get().cast<const OneRowRelation>(generate->child())) return generate;
    return {};
}
bool OptimizeOneRowRelationSubquery::has_correlated_subquery(const Ptr &plan) {
    return plan->exists([](const Ptr &node) {
        for (const auto &expression : node->expressions())
            if (SubqueryExpression<LogicalPlan>::has_correlated_subquery(*expression)) return true;
        return false;
    });
}
LogicalPlan::Ptr OptimizeOneRowRelationSubquery::rewrite(const Ptr &plan) const {
    auto projection = options_value().projection;
    projection.empty_to_null_ordering_compatible = false;
    return plan->transform_up_with_subqueries([&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto lateral = CurrentAccess::get().cast<const LateralJoin>(node); lateral && !lateral->condition()) {
            const auto &right = lateral->right();
            // Preserve source extractor/guard order and inspect the original
            // right plan, not just its collapsed candidate.
            if (const auto candidate = OneRowSubquery::unapply(right->plan(), options_value());
                candidate && !has_correlated_subquery(right->plan()) && right->join_cond().empty()) {
                if (const auto project = CurrentAccess::get().cast<const Project>(candidate)) {
                    auto list = strip(project->project_list().to_vector());
                    const auto left_output = lateral->left()->output();
                    list.insert(list.begin(), left_output.begin(), left_output.end());
                    if (const auto generator = CurrentAccess::get().cast<const Generate>(project->child()))
                        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(list), move_generator(*generator, lateral->left()), projection); }();
                    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(list), lateral->left(), projection); }();
                }
                if (const auto generator = CurrentAccess::get().cast<const Generate>(candidate)) return move_generator(*generator, lateral->left());
                throw CatalystInternalError("Unexpected plan when optimizing one row relation subquery: " + candidate->tree_string(), CurrentOrigin::get());
            }
        }
        return node->transform_expressions_up_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::SCALAR_SUBQUERY);
        }, unknown_rule_id, [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto scalar = CurrentAccess::get().cast<const ScalarSubquery>(expression);
            if (!scalar) return {};
            const auto candidate = OneRowSubquery::unapply(scalar->plan(), options_value());
            const auto project = CurrentAccess::get().cast<const Project>(candidate);
            if (!project || !CurrentAccess::get().cast<const OneRowRelation>(project->child()) ||
                has_correlated_subquery(scalar->plan()) || !scalar->join_cond().empty()) return {};
            if (project->project_list().size() != 1) throw std::logic_error("one-row scalar subquery must project exactly one expression");
            return SubExprUtils::strip_outer_reference(*project->project_list().front());
        });
    });
}
LogicalPlan::Ptr OptimizeOneRowRelationSubquery::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("OptimizeOneRowRelationSubquery: null plan");
    return options_value().enabled ? rewrite(plan) : plan;
}
} // namespace lemo::catalyst
