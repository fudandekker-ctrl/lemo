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
#include "cspark/catalyst/analysis/cte_substitution.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
#include <algorithm>
#include <tuple>
#include "cspark/catalyst/expressions/subquery_expression.hpp"
#include "cspark/catalyst/plans/logical/command.hpp"
namespace cspark::catalyst {
namespace {
void collect_commands(const LogicalPlan::Ptr &plan, LogicalPlan::Children &commands) {
    if (dynamic_cast<const Command *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) { commands.push_back(plan); return; }
    if (const auto *with = dynamic_cast<const UnresolvedWith *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        collect_commands(with->child(), commands);
        for (const auto &relation : with->cte_relations()) collect_commands(relation.second, commands);
    } else for (const auto &child : plan->children()) collect_commands(child, commands);
}
}
LogicalPlan::Ptr CTESubstitution::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null CTESubstitution plan");
    if (!plan->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_WITH)) return plan;
    LogicalPlan::Children commands;
    collect_commands(plan, commands);
    const bool force_inline = commands.size() > 1 || (commands.size() == 1 &&
        (settings_value().legacy_inline_cte_in_commands || !dynamic_cast<const CTEInChildrenMarker *>([&] { const auto command = commands.front(); return command ? &*command : nullptr; }())));
    Definitions definitions;
    Ptr substituted, first;
    switch (settings_value().precedence_policy) {
    case LegacyBehaviorPolicy::EXCEPTION:
        assert_no_name_conflicts(plan);
        std::tie(substituted, first) = traverse(plan, force_inline, {}, definitions);
        break;
    case LegacyBehaviorPolicy::LEGACY:
        substituted = legacy_traverse(plan, definitions);
        break;
    case LegacyBehaviorPolicy::CORRECTED:
        std::tie(substituted, first) = traverse(plan, force_inline, {}, definitions);
        break;
    default: throw std::invalid_argument("invalid LegacyBehaviorPolicy");
    }
    if (definitions.empty()) return substituted;
    if (!first) throw std::logic_error("CTE definitions without first substituted WITH");
    if (substituted == first) return with_cte_defs(substituted, definitions);
    bool done = false;
    return substituted->resolve_operators_down_with_pruning([&](const TreePatternBits &) { return !done; }, unknown_rule_id,
        [&](const Ptr &p) -> std::optional<Ptr> {
            if (p == first || std::count_if(p->children().begin(), p->children().end(), [](const Ptr &child) {
                return child->tree_pattern_bits().contains_pattern(TreePattern::CTE);
            }) > 1) {
                done = true;
                return with_cte_defs(p, definitions);
            }
            return {};
        });
}
void CTESubstitution::assert_no_name_conflicts(const Ptr &plan, std::vector<std::string> outer, bool start) const {
    if (const auto *with = dynamic_cast<const UnresolvedWith *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        auto names = outer;
        for (const auto &entry : with->cte_relations()) {
            const auto &name = entry.first;
            const auto &relation = entry.second;
            if (start && std::any_of(outer.begin(), outer.end(), [&](const std::string &prior) { return settings_value().resolver(prior, name); })) {
                throw QueryCompilationErrors::ambiguous_relation_alias_name_in_nested_cte_error(name);
            }
            assert_no_name_conflicts(relation->child(), names);
            names.push_back(name);
        }
        assert_no_name_conflicts(with->child(), names, false);
    } else {
        for (const auto &subquery : plan->subqueries()) assert_no_name_conflicts(subquery, outer);
        for (const auto &child : plan->children()) assert_no_name_conflicts(child, outer, false);
    }
}
LogicalPlan::Ptr CTESubstitution::legacy_traverse(const Ptr &plan, Definitions &defs) const {
    return plan->resolve_operators_up([&](const Ptr &p) -> std::optional<Ptr> {
        if (const auto *with = dynamic_cast<const UnresolvedWith *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (with->allow_recursion()) throw AnalysisException("RECURSIVE_CTE_IN_LEGACY_MODE", "42836", {}, with->origin(), "Recursive CTE in legacy mode");
            const auto relations = resolve_cte_relations(with->cte_relations(), true, false, {}, defs, false);
            return substitute_cte(with->child(), true, relations, {});
        }
        return {};
    });
}
std::pair<LogicalPlan::Ptr, LogicalPlan::Ptr> CTESubstitution::traverse(const Ptr &plan, bool force_inline,
    const Relations &outer, Definitions &defs) const {
    Ptr first;
    auto result = plan->resolve_operators_down_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_any_pattern({TreePattern::UNRESOLVED_WITH, TreePattern::PLAN_EXPRESSION});
    }, unknown_rule_id, [&](const Ptr &p) -> std::optional<Ptr> {
        if (const auto *with = dynamic_cast<const UnresolvedWith *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (with->allow_recursion() && force_inline) throw AnalysisException("RECURSIVE_CTE_WHEN_INLINING_IS_FORCED", "42836", {}, with->origin(), "Recursive CTE when inlining is forced");
            auto relations = resolve_cte_relations(with->cte_relations(), false, force_inline, outer, defs, with->allow_recursion());
            relations.insert(relations.end(), outer.begin(), outer.end());
            auto substituted = substitute_cte(traverse(with->child(), force_inline, relations, defs).first, force_inline, relations, {});
            if (!first) first = substituted;
            return substituted;
        }
        return p->transform_expressions_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::PLAN_EXPRESSION);
        }, unknown_rule_id, [&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
            if (const auto *subquery = dynamic_cast<const SubqueryExpression<LogicalPlan> *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
                return subquery->with_new_plan(apply(subquery->plan()));
            return {};
        });
    });
    return {result, first};
}
CTESubstitution::Relations CTESubstitution::resolve_cte_relations(const UnresolvedWith::Relations &relations,
    bool legacy, bool force_inline, const Relations &outer, Definitions &defs, bool allow_recursion) const {
    const bool always_inline = legacy || force_inline;
    Relations resolved = always_inline ? Relations{} : outer;
    for (const auto &entry : relations) {
        const auto &name = entry.first;
        const auto &relation = entry.second;
        Ptr inner = relation;
        if (!legacy) {
            auto nonconflicting = resolved;
            if (allow_recursion) nonconflicting.erase(std::remove_if(nonconflicting.begin(), nonconflicting.end(), [&](const auto &r) {
                return settings_value().resolver(r.first, name);
            }), nonconflicting.end());
            inner = traverse(relation, force_inline, nonconflicting, defs).first;
        }
        Recursive recursive;
        if (allow_recursion) recursive = std::make_pair(name, [&] { auto access = CurrentAccess::get(); return NodeFactory<CTERelationDef>::make(access, relation); }());
        auto substituted = substitute_cte(inner, always_inline, resolved, recursive);
        Def definition = recursive ? [&] { auto access = CurrentAccess::get(); return NodeFactory<CTERelationDef>::make(access, substituted, recursive->second->id(),
            recursive->second->original_plan_with_predicates(), recursive->second->under_subquery()); }() : [&] { auto access = CurrentAccess::get(); return NodeFactory<CTERelationDef>::make(access, substituted); }();
        if (!always_inline) defs.push_back(definition);
        resolved.insert(resolved.begin(), {name, definition});
    }
    return resolved;
}
LogicalPlan::Ptr CTESubstitution::resolve_with_cte_relations(const std::string &name, bool always_inline,
    const Relations &relations, const Recursive &recursive, const PlanningBorrow<const UnresolvedRelation> &unresolved) const {
    const auto make_ref = [&](const Def &definition, bool is_recursive) -> Ptr {
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<SubqueryAlias>::make(access, name, [&] { auto access = CurrentAccess::get(); return NodeFactory<CTERelationRef>::make(access, definition->id(), definition->resolved(),
            definition->output(), definition->is_streaming(), std::optional<Statistics>{}, is_recursive); }()); }();
    };
    if (recursive && settings_value().resolver(recursive->first, name)) return make_ref(recursive->second, true);
    for (const auto &[prior, definition] : relations) {
        if (settings_value().resolver(prior, name)) return always_inline ? definition->child() : make_ref(definition, false);
    }
    return unresolved;
}
LogicalPlan::Ptr CTESubstitution::substitute_cte(const Ptr &plan, bool always_inline, const Relations &relations,
    const Recursive &recursive) const {
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_any_pattern({TreePattern::RELATION_TIME_TRAVEL, TreePattern::UNRESOLVED_RELATION,
                                         TreePattern::PLAN_EXPRESSION, TreePattern::UNRESOLVED_IDENTIFIER});
    }, unknown_rule_id, [&](const Ptr &p) -> std::optional<Ptr> {
        if (auto relation = CurrentAccess::get().cast<const UnresolvedRelation>(p)) {
            if (relation->multipart_identifier().size() == 1)
                return resolve_with_cte_relations(relation->multipart_identifier().front(), always_inline, relations, recursive, relation);
        }
        return p->transform_expressions_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::PLAN_EXPRESSION);
        }, unknown_rule_id, [&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
            if (const auto *subquery = dynamic_cast<const SubqueryExpression<LogicalPlan> *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
                return subquery->with_new_plan(apply(substitute_cte(subquery->plan(), always_inline, relations, recursive)));
            return {};
        });
    });
}
LogicalPlan::Ptr CTESubstitution::with_cte_defs(const Ptr &plan, const Definitions &defs) {
    if (const auto *children = dynamic_cast<const CTEInChildrenMarker *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return children->with_cte_defs(defs);
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<WithCTE>::make(access, plan, defs); }();
}
} // namespace cspark::catalyst
