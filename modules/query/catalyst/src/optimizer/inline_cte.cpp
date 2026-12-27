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
#include "lemo/catalyst/optimizer/inline_cte.hpp"
#include "lemo/catalyst/analysis/deduplicate_relations.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
namespace lemo::catalyst {
namespace {
bool has_cte(const LogicalPlan::Ptr &plan) { return plan->tree_pattern_bits().contains_pattern(TreePattern::CTE); }
bool has_subquery_cte(const TreePatternBits &bits) {
    return bits.contains_pattern(TreePattern::PLAN_EXPRESSION) && bits.contains_pattern(TreePattern::CTE);
}
}
LogicalPlan::Ptr InlineCTE::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null InlineCTE plan");
    if (CurrentAccess::get().cast<const Subquery>(plan) || !has_cte(plan)) return plan;
    CTEMap map;
    build_cte_map(plan, map);
    clean_cte_map(map);
    return inline_cte(plan, map);
}
bool InlineCTE::should_inline(const CTERelationDef &definition, int64_t references) const {
    if (definition.materialized()) return false;
    if (!always_inline_value() && references > 1 && definition.get_tag_value(prefer_shared_aggregate).value_or(false))
        return false;
    return always_inline_value() || references == 1 ||
        (definition.deterministic() && !definition.has_self_reference_as_union_loop_ref()) ||
        definition.child()->exists([](const Ptr &p) {
            return [&] { const auto planning_range_0 = p->expressions(); return std::any_of(planning_range_0.begin(), planning_range_0.end(), [](const Expression::Ptr &e) {
                return CurrentAccess::get().cast<const OuterReference>(e) != nullptr;
            }); }();
        });
}
void InlineCTE::build_cte_map(const Ptr &plan, CTEMap &map, std::optional<int64_t> outer) {
    if (const auto with = CurrentAccess::get().cast<const WithCTE>(plan)) {
        const auto definitions = with->cte_defs();
        const bool duplicated = std::all_of(definitions.begin(), definitions.end(), [&](const auto &d) { return map.count(d->id()); });
        if (duplicated) {
            for (const auto &definition : definitions) {
                const auto &info = map.at(definition->id());
                if (info.container) map.at(*info.container).outgoing_refs.erase(definition->id());
            }
        } else {
            for (const auto &definition : definitions) map.insert_or_assign(definition->id(), CTEReferenceInfo{definition, 0, {}, true, outer});
            for (const auto &definition : definitions) build_cte_map(definition, map, definition->id());
            build_cte_map(with->plan(), map, outer);
        }
    } else if (const auto ref = CurrentAccess::get().cast<const CTERelationRef>(plan)) {
        auto &info = map.at(ref->cte_id());
        info = info.with_ref_count_increased(1);
        if (outer) map.at(*outer).increase_outgoing_ref_count(ref->cte_id(), 1);
    } else if (has_cte(plan)) {
        for (const auto &child : plan->children()) build_cte_map(child, map, outer);
        for (const auto &expression : plan->expressions()) if (has_subquery_cte(expression->tree_pattern_bits())) {
            expression->foreach([&](const Expression::Ptr &e) {
                if (const auto subquery = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(e)) build_cte_map(subquery->plan(), map, outer);
            });
        }
    }
}
void InlineCTE::clean_cte_map(CTEMap &map) {
    for (auto it = map.rbegin(); it != map.rend(); ++it) {
        // Snapshot like Scala's immutable case-class value; outgoingRefs is not changed here.
        const auto info = it->second;
        if (info.ref_count == 0) for (const auto &[id, count] : info.outgoing_refs) {
            auto &referenced = map.at(id);
            referenced = referenced.with_ref_count_decreased(count);
        }
    }
}
LogicalPlan::Ptr InlineCTE::inline_cte(const Ptr &plan, CTEMap &map) const {
    if (const auto with = CurrentAccess::get().cast<const WithCTE>(plan)) {
        WithCTE::Definitions retained;
        for (const auto &definition : with->cte_defs()) {
            auto &info = map.at(definition->id());
            if (info.ref_count > 0) {
                auto updated = CurrentAccess::get().cast<const CTERelationDef>(
                    info.cte_def->with_new_children({inline_cte(info.cte_def->child(), map)}));
                const bool decision = should_inline(*updated, info.ref_count);
                info.cte_def = updated; info.should_inline = decision;
                if (!decision) retained.push_back(updated);
            } else if (keep_dangling_relations_value()) retained.push_back(info.cte_def);
        }
        auto inlined = inline_cte(with->plan(), map);
        return retained.empty() ? inlined : [&] { auto access = CurrentAccess::get(); return NodeFactory<WithCTE>::make(access, inlined, std::move(retained)); }();
    }
    if (const auto ref = CurrentAccess::get().cast<const CTERelationRef>(plan)) {
        const auto &info = map.at(ref->cte_id());
        if (!info.should_inline) return plan;
        if (ref->output_set() == info.cte_def->output_set()) return info.cte_def->child();
        const auto &child = info.cte_def->child();
        const auto cte_plan = [&] { auto access = CurrentAccess::get(); return NodeFactory<DeduplicateRelations>::make(access); }()->apply([&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, child, child, JoinType::parse("inner")); }())->children()[1];
        const auto targets = ref->output(), sources = cte_plan->output();
        Project::ProjectList projection;
        for (size_t i = 0; i < std::min(targets.size(), sources.size()); ++i) {
            if (sources[i]->semantic_equals(*targets[i])) projection.push_back(targets[i]);
            else projection.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, sources[i], targets[i]->name(), targets[i]->expr_id()); }());
        }
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(projection), cte_plan); }();
    }
    if (!has_cte(plan)) return plan;
    LogicalPlan::Children children;
    for (const auto &child : plan->children()) children.push_back(inline_cte(child, map));
    return plan->with_new_children(std::move(children))->transform_expressions_with_pruning(has_subquery_cte, unknown_rule_id,
        [&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
            if (const auto subquery = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(e))
                return subquery->with_new_plan(inline_cte(subquery->plan(), map));
            return {};
        });
}
} // namespace lemo::catalyst
