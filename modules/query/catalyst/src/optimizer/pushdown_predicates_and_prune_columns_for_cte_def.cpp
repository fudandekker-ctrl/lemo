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
#include "lemo/catalyst/optimizer/pushdown_predicates_and_prune_columns_for_cte_def.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
namespace lemo::catalyst {
namespace {
using Expr = Expression::Ptr;
using Mapping = std::vector<std::pair<AttributePtr, AttributePtr>>;
Expr restore(const Expr &expression, const Mapping &mapping) {
    return expression->transform_down([&](const Expr &e) -> std::optional<Expr> {
        if (!dynamic_cast<const Attribute *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return {};
        for (const auto &entry : mapping) if (entry.first->semantic_equals(*e)) return entry.second;
        return {};
    });
}
bool is_true(const Expression::Children &predicates) {
    return predicates.size() == 1 && predicates.front()->fast_equals(*Literal::true_literal());
}
Expr combine(const Expression::Children &predicates, bool conjunction) {
    if (predicates.empty()) throw std::logic_error("cannot combine empty CTE predicates");
    Expr result = predicates.front();
    for (size_t i = 1; i < predicates.size(); ++i)
        result = conjunction ? Expr([&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, result, predicates[i]); }()) : Expr([&] { auto access = CurrentAccess::get(); return NodeFactory<Or>::make(access, result, predicates[i]); }());
    return result;
}
bool needs_pruning(const LogicalPlan::Ptr &plan, const AttributeSet &attributes) {
    const auto output = plan->output_set();
    return attributes.size() < output.size() && attributes.subset_of(output);
}
bool can_prune_materialized(const CTERelationDef &definition, const AttributeSet &attributes) {
    // Keep a row carrier and only map layouts with a unique slot per attribute.
    return attributes.size() != 0 && definition.output().size() == definition.output_set().size();
}
}
LogicalPlan::Ptr PushdownPredicatesAndPruneColumnsForCTEDef::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null CTE pushdown plan");
    if (dynamic_cast<const Subquery *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || !plan->tree_pattern_bits().contains_pattern(TreePattern::CTE)) return plan;
    CTEMap map;
    gather(plan, map);
    return push_down(plan, map);
}
void PushdownPredicatesAndPruneColumnsForCTEDef::gather(const Ptr &plan, CTEMap &map) const {
    if (const auto with = CurrentAccess::get().cast<const WithCTE>(plan)) {
        const auto &definitions = with->cte_defs();
        for (size_t i = 0; i < definitions.size(); ++i) {
            gather(definitions[i]->child(), map);
            map.insert_or_assign(definitions[i]->id(), CTEInfo{definitions[i], i, {}, {}});
        }
        gather(with->plan(), map);
        return;
    }
    const auto operation = this->operation()->unapply(plan);
    const auto ref = operation ? CurrentAccess::get().cast<const CTERelationRef>(operation->child) : PlanningBorrow<const CTERelationRef>{};
    if (ref) {
        auto &info = map.at(ref->cte_id());
        const auto output = info.definition->output(), ref_output = ref->output();
        if (output.size() != ref_output.size()) throw std::invalid_argument("CTE reference width must match analyzed definition");
        Mapping mapping;
        for (size_t i = 0; i < output.size(); ++i) {
            auto found = std::find_if(mapping.begin(), mapping.end(), [&](const auto &entry) { return entry.first->fast_equals(*ref_output[i]); });
            if (found == mapping.end()) mapping.emplace_back(ref_output[i], output[i]);
            else found->second = output[i];
        }
        if (!info.definition->materialized() && !is_true(info.predicates)) {
            Expression::Children filtered;
            for (const auto &predicate : operation->filters) {
                const bool forward = predicate->exists([&](const Expr &e) {
                    const auto *subquery = dynamic_cast<const SubqueryExpression<LogicalPlan> *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
                    return subquery && subquery->plan()->exists([&](const Ptr &p) {
                        const auto *r = dynamic_cast<const CTERelationRef *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
                        if (!r) return false;
                        const auto found = map.find(r->cte_id());
                        return found == map.end() || found->second.precedence >= info.precedence;
                    });
                });
                if (!forward) {
                    auto restored = restore(predicate, mapping);
                    if (restored->references().subset_of(info.definition->output_set())) filtered.push_back(std::move(restored));
                }
            }
            if (filtered.empty()) info.predicates = {Literal::true_literal()};
            else info.predicates.push_back(combine(filtered, true));
        }
        for (const auto &project : operation->projects) {
            const auto references = project->references();
            for (const auto &attribute : references.iterator())
                info.attributes = info.attributes.united(restore(attribute, mapping)->references());
        }
        for (const auto &predicate : operation->filters) {
            const auto references = predicate->references();
            for (const auto &attribute : references.iterator())
                info.attributes = info.attributes.united(restore(attribute, mapping)->references());
        }
        // Recurse only after finishing the current map entry: insertion in a
        // subquery can rehash the C++ table and invalidate entry references.
        for (const auto &subquery : plan->subqueries_all()) gather(subquery, map);
        return;
    }
    for (const auto &child : plan->children()) gather(child, map);
    for (const auto &subquery : plan->subqueries()) gather(subquery, map);
}
LogicalPlan::Ptr PushdownPredicatesAndPruneColumnsForCTEDef::push_down(const Ptr &plan, const CTEMap &map) {
    return plan->transform_with_subqueries([&](const Ptr &p) -> std::optional<Ptr> {
        if (const auto definition = CurrentAccess::get().cast<const CTERelationDef>(p)) {
            const auto &info = map.at(definition->id());
            if (definition->materialized()) {
                // The fence prevents consumer predicates from limiting production.
                // Shared storage still needs a carrier for rows with no demanded columns.
                if (!can_prune_materialized(*definition, info.attributes) ||
                        !needs_pruning(definition->child(), info.attributes)) return {};
                auto access = CurrentAccess::get();
                const auto attributes = info.attributes.to_seq();
                const auto child = NodeFactory<Project>::make(access,
                    Project::ProjectList(attributes.begin(), attributes.end()), definition->child());
                return NodeFactory<CTERelationDef>::make(access, child, definition->id(),
                    std::nullopt, definition->under_subquery(), true);
            }
            const auto &old = definition->original_plan_with_predicates();
            const auto original = old ? old->first : definition->child();
            const Expression::Children previous = old ? old->second : Expression::Children{};
            const bool new_predicate = std::any_of(info.predicates.begin(), info.predicates.end(), [&](const Expr &e) {
                return std::none_of(previous.begin(), previous.end(), [&](const Expr &old) { return old->semantic_equals(*e); });
            });
            if (!is_true(info.predicates) && new_predicate) {
                Ptr child = original;
                if (needs_pruning(original, info.attributes)) {
                    const auto attributes = info.attributes.to_seq();
                    child = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(attributes.begin(), attributes.end()), child); }();
                }
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<CTERelationDef>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, combine(info.predicates, false), child); }(), definition->id(), CTERelationDef::OriginalPlanWithPredicates{original, info.predicates}); }();
            }
            if (needs_pruning(definition->child(), info.attributes)) {
                const auto attributes = info.attributes.to_seq();
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<CTERelationDef>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(attributes.begin(), attributes.end()), definition->child()); }(), definition->id(), CTERelationDef::OriginalPlanWithPredicates{original, previous}); }();
            }
        } else if (const auto ref = CurrentAccess::get().cast<const CTERelationRef>(p)) {
            const auto &info = map.at(ref->cte_id());
            if (info.definition->materialized() && !can_prune_materialized(*info.definition, info.attributes)) return {};
            if (needs_pruning(info.definition->child(), info.attributes)) {
                const auto definition_output = info.definition->output(), output = ref->output();
                LogicalPlan::Attributes next;
                for (const auto &attribute : info.attributes.to_seq()) {
                    const auto found = std::find_if(definition_output.begin(), definition_output.end(), [&](const auto &a) { return a->fast_equals(*attribute); });
                    if (found == definition_output.end()) throw std::logic_error("pruned CTE attribute absent from definition output");
                    next.push_back(output.at(static_cast<size_t>(found - definition_output.begin())));
                }
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<CTERelationRef>::make(access, ref->cte_id(), ref->resolved(), std::move(next), ref->is_streaming(), ref->stats_opt(), ref->recursive()); }();
            }
        }
        return {};
    });
}
LogicalPlan::Ptr CleanUpTempCTEInfo::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null CTE cleanup plan");
    // Source cleanup is an ordinary-plan traversal, deliberately not the
    // subquery-aware traversal used by pushdown.
    return plan->transform_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::CTE); }, unknown_rule_id,
        [](const Ptr &p) -> std::optional<Ptr> {
            const auto definition = CurrentAccess::get().cast<const CTERelationDef>(p);
            if (!definition || !definition->original_plan_with_predicates()) return {};
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<CTERelationDef>::make(access, definition->child(), definition->id(), std::nullopt, definition->under_subquery(), definition->materialized()); }();
        });
}
} // namespace lemo::catalyst
