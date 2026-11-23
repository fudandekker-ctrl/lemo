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
#include "cspark/catalyst/analysis/resolve_with_cte.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/analysis/unresolved_subquery_column_aliases.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"
namespace cspark::catalyst {
namespace {
bool has_cte(const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::CTE); }
}
LogicalPlan::Ptr ResolveWithCTE::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null CTE resolution plan");
    if (!has_cte(plan->tree_pattern_bits())) return plan;
    Definitions definitions;
    return resolve_with_cte(plan, definitions);
}
LogicalPlan::Ptr ResolveWithCTE::resolve_with_cte(const Ptr &plan, Definitions &definitions) {
    // Source intentionally omits ruleId: map publication is an invocation-local
    // side effect, so no ineffective-rule cache may suppress a later pass.
    return plan->resolve_operators_down_with_pruning(has_cte, unknown_rule_id,
        [&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto with = std::dynamic_pointer_cast<const WithCTE>(node)) {
            WithCTE::Definitions updated;
            for (const auto &definition : with->cte_defs()) {
                if (!definition->has_self_reference_as_cte_ref()) {
                    if (definition->resolved()) definitions.insert_or_assign(definition->id(), definition);
                    updated.push_back(definition);
                    continue;
                }
                check_number_of_self_references(definition);
                const auto alias = std::dynamic_pointer_cast<const SubqueryAlias>(definition->child());
                std::shared_ptr<const UnresolvedSubqueryColumnAliases> column_alias;
                Ptr body;
                if (alias) {
                    body = alias->child();
                    column_alias = std::dynamic_pointer_cast<const UnresolvedSubqueryColumnAliases>(body);
                    if (column_alias) body = column_alias->child();
                }
                const auto distinct = std::dynamic_pointer_cast<const Distinct>(body);
                if (distinct) body = distinct->child();
                const auto uni = std::dynamic_pointer_cast<const Union>(body);
                if (!alias || !uni || uni->children().size() != 2 || uni->by_name() || uni->allow_missing_col()) {
                    throw AnalysisException("INVALID_RECURSIVE_CTE", "42836", {}, CurrentOrigin::get(), "Invalid recursive CTE shape");
                }
                const auto &anchor = uni->children()[0];
                if (!anchor->resolved()) { updated.push_back(definition); continue; }
                std::optional<std::vector<std::string>> names;
                if (column_alias) names = column_alias->output_column_names();
                auto recursion = rewrite_recursive_cte_refs(uni->children()[1], anchor, definition->id(), names);
                Ptr loop_anchor = anchor;
                if (distinct) {
                    loop_anchor = std::make_shared<Distinct>(anchor);
                    recursion = std::make_shared<Except>(recursion,
                        std::make_shared<UnionLoopRef>(definition->id(), anchor->output(), true), false);
                }
                Ptr loop = std::make_shared<UnionLoop>(definition->id(), loop_anchor, recursion);
                if (column_alias) loop = column_alias->with_new_children({loop});
                const auto rewritten_alias = alias->with_new_children({loop});
                updated.push_back(std::dynamic_pointer_cast<const CTERelationDef>(definition->with_new_children({rewritten_alias})));
            }
            return std::make_shared<WithCTE>(with->plan(), std::move(updated));
        }
        if (const auto reference = std::dynamic_pointer_cast<const CTERelationRef>(node); reference && !reference->resolved()) {
            const auto found = definitions.find(reference->cte_id());
            if (found == definitions.end()) return {};
            const auto &definition = found->second;
            return std::make_shared<CTERelationRef>(definition->id(), definition->resolved(), definition->output(), definition->is_streaming());
        }
        return node->transform_expressions_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::PLAN_EXPRESSION) && has_cte(bits);
        }, unknown_rule_id, [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            if (const auto subquery = std::dynamic_pointer_cast<const SubqueryExpression<LogicalPlan>>(expression)) {
                return subquery->with_new_plan(resolve_with_cte(subquery->plan(), definitions));
            }
            return {};
        });
    });
}
LogicalPlan::Ptr ResolveWithCTE::rewrite_recursive_cte_refs(const Ptr &recursion, const Ptr &anchor,
    int64_t cte_id, const std::optional<std::vector<std::string>> &names) {
    return recursion->transform_with_pruning(has_cte, unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
        const auto ref = std::dynamic_pointer_cast<const CTERelationRef>(node);
        if (!ref || !ref->recursive() || ref->cte_id() != cte_id) return {};
        Ptr result = std::make_shared<UnionLoopRef>(ref->cte_id(), anchor->output(), false);
        if (names) result = std::make_shared<UnresolvedSubqueryColumnAliases>(*names, result);
        return result;
    });
}
void ResolveWithCTE::check_number_of_self_references(const std::shared_ptr<const CTERelationDef> &definition) {
    const auto references = definition->collect_with_subqueries<std::shared_ptr<const CTERelationRef>>(
        [&](const Ptr &node) -> std::optional<std::shared_ptr<const CTERelationRef>> {
            const auto ref = std::dynamic_pointer_cast<const CTERelationRef>(node);
            if (ref && ref->cte_id() == definition->id()) return ref;
            return {};
        });
    if (references.size() > 1) throw AnalysisException("INVALID_RECURSIVE_REFERENCE.NUMBER", "42836", {}, definition->origin(), "Multiple recursive CTE references");
}
void ResolveWithCTE::check_if_self_reference_is_placed_correctly(const Ptr &plan, int64_t cte_id, bool allow) {
    if (!plan) throw std::invalid_argument("null recursive reference position plan");
    if (const auto join = std::dynamic_pointer_cast<const Join>(plan)) {
        const auto &type = join->join_type();
        bool left = false, right = false;
        if (std::dynamic_pointer_cast<const Inner>(type)) left = right = allow;
        else if (std::dynamic_pointer_cast<const LeftOuter>(type) || std::dynamic_pointer_cast<const LeftSemi>(type) || std::dynamic_pointer_cast<const LeftAnti>(type)) left = allow;
        else if (std::dynamic_pointer_cast<const RightOuter>(type)) right = allow;
        check_if_self_reference_is_placed_correctly(join->left(), cte_id, left);
        check_if_self_reference_is_placed_correctly(join->right(), cte_id, right);
    } else if (const auto aggregate = std::dynamic_pointer_cast<const Aggregate>(plan)) {
        check_if_self_reference_is_placed_correctly(aggregate->child(), cte_id, false);
    } else if (const auto ref = std::dynamic_pointer_cast<const UnionLoopRef>(plan); ref && !allow && ref->loop_id() == cte_id) {
        throw AnalysisException("INVALID_RECURSIVE_REFERENCE.PLACE", "42836", {}, CurrentOrigin::get(), "Invalid recursive CTE reference position");
    } else {
        for (const auto &child : plan->children()) check_if_self_reference_is_placed_correctly(child, cte_id, allow);
    }
}
} // namespace cspark::catalyst
