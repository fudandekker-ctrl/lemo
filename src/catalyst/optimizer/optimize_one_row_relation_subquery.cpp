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
#include "cspark/catalyst/optimizer/optimize_one_row_relation_subquery.hpp"
#include "cspark/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/lateral_subquery.hpp"
namespace cspark::catalyst {
namespace {
Project::ProjectList strip(const Project::ProjectList &list) {
    Project::ProjectList result;
    for (const auto &expression : list) {
        auto named = std::dynamic_pointer_cast<const NamedExpression>(SubExprUtils::strip_outer_reference(*expression));
        if (!named) throw std::logic_error("one-row projection lost NamedExpression");
        result.push_back(std::move(named));
    }
    return result;
}
LogicalPlan::Ptr move_generator(const Generate &generator, const LogicalPlan::Ptr &left) {
    const auto stripped = generator.transform_expressions([](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (const auto *outer = dynamic_cast<const OuterReference *>(expression.get())) return outer->expression();
        return {};
    });
    return stripped->with_new_children({left});
}
}
std::shared_ptr<const UnaryNode> OptimizeOneRowRelationSubquery::OneRowSubquery::unapply(
    const Ptr &plan, const OptimizeOneRowRelationSubqueryOptions &options) {
    auto collapsed = CollapseProject(options.collapse_project).apply([&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateSubqueryAliases>::make(access); }()->apply(plan), options.always_inline);
    if (const auto project = std::dynamic_pointer_cast<const Project>(collapsed)) {
        if (dynamic_cast<const OneRowRelation *>(project->child().get())) return project;
        if (const auto *generate = dynamic_cast<const Generate *>(project->child().get()))
            if (dynamic_cast<const OneRowRelation *>(generate->child().get())) return project;
    }
    if (const auto generate = std::dynamic_pointer_cast<const Generate>(collapsed))
        if (dynamic_cast<const OneRowRelation *>(generate->child().get())) return generate;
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
    auto projection = options_.projection;
    projection.empty_to_null_ordering_compatible = false;
    return plan->transform_up_with_subqueries([&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto *lateral = dynamic_cast<const LateralJoin *>(node.get()); lateral && !lateral->condition()) {
            const auto &right = lateral->right();
            // Preserve source extractor/guard order and inspect the original
            // right plan, not just its collapsed candidate.
            if (const auto candidate = OneRowSubquery::unapply(right->plan(), options_);
                candidate && !has_correlated_subquery(right->plan()) && right->join_cond().empty()) {
                if (const auto *project = dynamic_cast<const Project *>(candidate.get())) {
                    auto list = strip(project->project_list());
                    const auto left_output = lateral->left()->output();
                    list.insert(list.begin(), left_output.begin(), left_output.end());
                    if (const auto *generator = dynamic_cast<const Generate *>(project->child().get()))
                        return std::make_shared<Project>(std::move(list), move_generator(*generator, lateral->left()), projection);
                    return std::make_shared<Project>(std::move(list), lateral->left(), projection);
                }
                if (const auto *generator = dynamic_cast<const Generate *>(candidate.get())) return move_generator(*generator, lateral->left());
                throw std::logic_error("Unexpected plan when optimizing one row relation subquery");
            }
        }
        return node->transform_expressions_up_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::SCALAR_SUBQUERY);
        }, unknown_rule_id, [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto *scalar = dynamic_cast<const ScalarSubquery *>(expression.get());
            if (!scalar) return {};
            const auto candidate = OneRowSubquery::unapply(scalar->plan(), options_);
            const auto *project = dynamic_cast<const Project *>(candidate.get());
            if (!project || !dynamic_cast<const OneRowRelation *>(project->child().get()) ||
                has_correlated_subquery(scalar->plan()) || !scalar->join_cond().empty()) return {};
            if (project->project_list().size() != 1) throw std::logic_error("one-row scalar subquery must project exactly one expression");
            return SubExprUtils::strip_outer_reference(*project->project_list().front());
        });
    });
}
LogicalPlan::Ptr OptimizeOneRowRelationSubquery::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("OptimizeOneRowRelationSubquery: null plan");
    return options_.enabled ? rewrite(plan) : plan;
}
} // namespace cspark::catalyst
