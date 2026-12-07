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
#include "lemo/catalyst/analysis/deduplicate_relations.hpp"
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/catalyst/plans/logical/as_of_join.hpp"
#include "lemo/catalyst/analysis/multi_instance_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/plans/logical/attach_distributed_sequence.hpp"
#include "lemo/catalyst/plans/logical/script_transformation.hpp"
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
#include <typeindex>
#include <unordered_map>
#include <unordered_set>
namespace lemo::catalyst {
namespace {
using Plan = LogicalPlan::Ptr;
using Named = LogicalPlan::Named;
using Attrs = LogicalPlan::Attributes;
using Names = std::vector<Named>;
using ExprIdMap = std::unordered_map<std::type_index, std::unordered_set<int64_t>>;
using Renewed = std::pair<Plan, bool>;
AttributeSet aliases(const Names &expressions) {
    std::vector<Expression::Ptr> found;
    for (const auto &e : expressions) if (const auto *a = dynamic_cast<const Alias *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) found.push_back(a->to_attribute());
    return AttributeSet::from_expressions(found);
}
Names new_aliases(const Names &expressions) {
    AttributeMap<Named>::Entries entries;
    for (const auto &e : expressions) if (const auto *a = dynamic_cast<const Alias *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) entries.emplace_back(a->to_attribute(), a->new_instance());
    const AttributeMap<Named> mapping(std::move(entries));
    Names result;
    for (const auto &e : expressions) {
        if (const auto *a = dynamic_cast<const Alias *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) result.push_back(*mapping.get(*a->to_attribute()));
        else result.push_back(e);
    }
    return result;
}
AttributePtr fresh_attr(const AttributePtr &a) {
    auto result = CurrentAccess::get().cast<const Attribute>(a->new_instance());
    if (!result) throw std::logic_error("newInstance changed attribute kind");
    return result;
}
Attrs fresh_attrs(const Attrs &attrs) { Attrs result; for (const auto &a : attrs) result.push_back(fresh_attr(a)); return result; }
Names fresh_names(const Names &names) { Names result; for (const auto &a : names) result.push_back(a->new_instance()); return result; }
template<class F> Plan copied(const Plan &old, F action) {
    auto result = CurrentOrigin::with_origin(old->origin(), action);
    result->copy_tags_from(*old); return result;
}
Names names_of(const Plan &plan) {
    if (const auto *p = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return p->project_list().to_vector();
    if (const auto *a = dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return a->aggregate_expressions();
    if (const auto *s = dynamic_cast<const SerializeFromObject *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return s->serializer();
    if (const auto *w = dynamic_cast<const Window *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return w->window_expressions();
    throw std::logic_error("unexpected named-output renewal");
}
Plan replace_names(const Plan &old, Names names) {
    return copied(old, [&]() -> Plan {
        if (const auto *p = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = old; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, names, p->child(), p->projection_options()); }();
        if (const auto *a = dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = old; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, a->grouping_expressions(), names, a->child(), a->hint()); }();
        if (const auto *s = dynamic_cast<const SerializeFromObject *>([&] { const auto planning_checked_borrow = old; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<SerializeFromObject>::make(access, names, s->child()); }();
        if (const auto *w = dynamic_cast<const Window *>([&] { const auto planning_checked_borrow = old; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Window>::make(access, names, w->partition_spec(), w->order_spec(), w->child(), w->hint()); }();
        throw std::logic_error("unexpected named-output replacement");
    });
}
Plan replace_outputs(const Plan &old, Attrs output) {
    return copied(old, [&]() -> Plan {
        if (const auto *g = dynamic_cast<const Generate *>([&] { const auto planning_checked_borrow = old; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Generate>::make(access, g->generator(), g->unrequired_child_index(), g->outer(), g->qualifier(), output, g->child()); }();
        if (const auto *e = dynamic_cast<const Expand *>([&] { const auto planning_checked_borrow = old; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Expand>::make(access, e->projections(), output, e->child()); }();
        if (const auto *s = dynamic_cast<const ScriptTransformation *>([&] { const auto planning_checked_borrow = old; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<ScriptTransformation>::make(access, s->script(), output, s->child(), s->ioschema()); }();
        if (const auto *a = dynamic_cast<const AttachDistributedSequence *>([&] { const auto planning_checked_borrow = old; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<AttachDistributedSequence>::make(access, output.at(0), a->child()); }();
        throw std::logic_error("unexpected explicit-output replacement");
    });
}
Renewed renew(ExprIdMap &, const Plan &);
Renewed deduplicate(ExprIdMap &existing, const Plan &plan) {
    if (plan->children().empty()) return {plan, false};
    bool changed = false;
    LogicalPlan::Children children;
    for (const auto &child : plan->children()) {
        auto renewed = renew(existing, child); children.push_back(renewed.first); changed |= renewed.second;
    }
    auto subqueries = plan->transform_expressions([&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (const auto *subquery = dynamic_cast<const SubqueryExpression<LogicalPlan> *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            auto renewed = renew(existing, subquery->plan()); changed |= renewed.second;
            return subquery->with_new_plan(renewed.first);
        }
        return {};
    });
    if (!changed) return {plan, false};
    auto updated = subqueries->with_new_children(children);
    if (subqueries->children_resolved()) {
        Attrs before, after;
        for (const auto &child : plan->children()) { const auto out = child->output(); before.insert(before.end(), out.begin(), out.end()); }
        for (const auto &child : children) { const auto out = child->output(); after.insert(after.end(), out.begin(), out.end()); }
        AttributeMap<AttributePtr>::Entries mapping;
        for (size_t i = 0; i < std::min(before.size(), after.size()); ++i)
            if (before[i]->expr_id() != after[i]->expr_id()) mapping.emplace_back(before[i], after[i]);
        if (!mapping.empty()) updated = updated->rewrite_attrs(AttributeMap<AttributePtr>(std::move(mapping)));
    }
    return {updated, true};
}
Renewed renew(ExprIdMap &existing, const Plan &plan) {
    if (plan->is_streaming()) return {plan, false};
    auto renewed = deduplicate(existing, plan);
    const auto &current = renewed.first;
    const bool renewable = dynamic_cast<const MultiInstanceRelation *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
        dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const SerializeFromObject *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
        dynamic_cast<const Window *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const Generate *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
        dynamic_cast<const Expand *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const AttachDistributedSequence *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
        dynamic_cast<const ScriptTransformation *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (!renewable || !current->resolved()) return renewed;
    Attrs tracked;
    std::function<Plan()> replace;
    if (const auto *m = dynamic_cast<const MultiInstanceRelation *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        tracked = current->output(); replace = [=] { return m->new_instance(); };
    } else if (dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        tracked = aliases(names_of(current)).to_seq(); replace = [=] { return replace_names(current, new_aliases(names_of(current))); };
    } else if (dynamic_cast<const SerializeFromObject *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const Window *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        for (const auto &n : names_of(current)) tracked.push_back(n->to_attribute());
        replace = [=] { return replace_names(current, fresh_names(names_of(current))); };
    } else if (const auto *g = dynamic_cast<const Generate *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        tracked = g->generator_output(); replace = [=] { return replace_outputs(current, fresh_attrs(g->generator_output())); };
    } else if (dynamic_cast<const Expand *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const AttachDistributedSequence *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        tracked = current->produced_attributes().to_seq();
        replace = [=] { return replace_outputs(current, fresh_attrs(dynamic_cast<const Expand *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ? current->output() : current->produced_attributes().to_seq())); };
    } else if (dynamic_cast<const ScriptTransformation *>([&] { const auto planning_checked_borrow = current; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        tracked = current->output(); replace = [=] { return replace_outputs(current, fresh_attrs(current->output())); };
    } else return renewed;
    if (tracked.empty()) return renewed;
    const auto &node = *current;
    auto &seen = existing[std::type_index(typeid(node))];
    for (const auto &a : tracked) if (seen.count(a->expr_id().id)) {
        auto replacement = CurrentOrigin::with_origin(plan->origin(), replace); replacement->copy_tags_from(*plan);
        return {replacement, true};
    }
    for (const auto &a : tracked) seen.insert(a->expr_id().id);
    return renewed;
}
struct PlanHash { size_t operator()(const Plan &p) const { return p->hash_code(); } };
struct PlanEquals { bool operator()(const Plan &a, const Plan &b) const { return a->fast_equals(*b); } };
using Replacements = std::unordered_map<Plan, Plan, PlanHash, PlanEquals>;
void collect_conflicts(const Plan &plan, const AttributeSet &conflicts, Replacements &mapping) {
    const auto remember = [&](Plan replacement) { replacement->copy_tags_from(*plan); mapping.insert_or_assign(plan, std::move(replacement)); };
    if (const auto *m = dynamic_cast<const MultiInstanceRelation *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); m && !plan->output_set().intersect(conflicts).empty()) {
        remember(CurrentOrigin::with_origin(plan->origin(), [&] { return m->new_instance(); })); return;
    }
    if (dynamic_cast<const SerializeFromObject *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !plan->output_set().intersect(conflicts).empty()) {
        remember(replace_names(plan, fresh_names(names_of(plan)))); return;
    }
    if (const auto *p = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        const auto named_aliases = aliases(p->project_list().to_vector());
        if (!named_aliases.intersect(conflicts).empty()) { remember(replace_names(plan, new_aliases(p->project_list().to_vector()))); return; }
        bool outer_conflict = false;
        for (const auto &e : p->project_list()) if (const auto *o = dynamic_cast<const OuterReference *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) outer_conflict |= conflicts.contains(*o->to_attribute());
        if (outer_conflict) {
            Names expressions;
            for (const auto &e : p->project_list()) {
                if (const auto *o = dynamic_cast<const OuterReference *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); o && conflicts.contains(*o->to_attribute())) expressions.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, e, o->name()); }());
                else expressions.push_back(e);
            }
            remember(replace_names(plan, std::move(expressions))); return;
        }
        if (named_aliases.size() == p->project_list().size()) return;
    }
    if (const auto *a = dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        const auto named_aliases = aliases(a->aggregate_expressions());
        if (!named_aliases.intersect(conflicts).empty()) { remember(replace_names(plan, new_aliases(a->aggregate_expressions()))); return; }
        if (named_aliases.size() == a->aggregate_expressions().size()) return;
    }
    if (dynamic_cast<const AttachDistributedSequence *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !plan->produced_attributes().intersect(conflicts).empty()) {
        remember(replace_outputs(plan, fresh_attrs(plan->produced_attributes().to_seq()))); return;
    }
    if (const auto *g = dynamic_cast<const Generate *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); g && !plan->produced_attributes().intersect(conflicts).empty()) {
        remember(replace_outputs(plan, fresh_attrs(g->generator_output()))); return;
    }
    if (const auto *e = dynamic_cast<const Expand *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); e && !plan->produced_attributes().intersect(conflicts).empty()) {
        auto output = e->output(); const auto produced = e->produced_attributes();
        for (auto &a : output) if (produced.contains(*a)) a = fresh_attr(a);
        remember(replace_outputs(plan, std::move(output))); return;
    }
    if (const auto *w = dynamic_cast<const Window *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); w && !w->window_output_set().intersect(conflicts).empty()) {
        remember(replace_names(plan, new_aliases(w->window_expressions()))); return;
    }
    if (dynamic_cast<const ScriptTransformation *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !plan->output_set().intersect(conflicts).empty()) {
        remember(replace_outputs(plan, fresh_attrs(plan->output()))); return;
    }
    for (const auto &child : plan->children()) collect_conflicts(child, conflicts, mapping);
}
Plan dedup_right(const Plan &left, const Plan &right) {
    Replacements mapping; collect_conflicts(right, left->output_set().intersect(right->output_set()), mapping);
    if (mapping.empty()) return right;
    return right->transform_up_with_new_output([&](const Plan &old) -> std::optional<std::pair<Plan, LogicalPlan::AttrMapping>> {
        const auto found = mapping.find(old);
        if (found == mapping.end()) return std::make_pair(old, LogicalPlan::AttrMapping{});
        LogicalPlan::AttrMapping outputs; const auto before = old->output(), after = found->second->output();
        for (size_t i = 0; i < std::min(before.size(), after.size()); ++i) outputs.emplace_back(before[i], after[i]);
        return std::make_pair(found->second, std::move(outputs));
    });
}
bool no_missing_input(const Plan &plan) { return !plan->exists([](const Plan &p) { return !p->missing_input().empty(); }); }
} // namespace
LogicalPlan::Ptr DeduplicateRelations::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null DeduplicateRelations plan");
    ExprIdMap existing;
    const auto renewed = renew(existing, plan).first;
    return renewed->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::JOIN) || bits.contains_pattern(TreePattern::LATERAL_JOIN) ||
            bits.contains_pattern(TreePattern::AS_OF_JOIN) || bits.contains_pattern(TreePattern::INTERSECT) ||
            bits.contains_pattern(TreePattern::EXCEPT) || bits.contains_pattern(TreePattern::UNION) || bits.contains_pattern(TreePattern::COMMAND);
    }, rule_id(), [](const Ptr &p) -> std::optional<Ptr> {
        if (!p->children_resolved()) return p;
        if (const auto *j = dynamic_cast<const Join *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); j && !j->duplicate_resolved() && no_missing_input(j->right()))
            return copied(p, [&]() -> Plan { return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, j->left(), dedup_right(j->left(), j->right()), j->join_type(), j->condition(), j->hint()); }(); });
        if (const auto *j = dynamic_cast<const LateralJoin *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); j && j->right()->resolved() && !j->duplicate_resolved() && no_missing_input(j->right()->plan()))
            return copied(p, [&]() -> Plan { return [&] { auto access = CurrentAccess::get(); return NodeFactory<LateralJoin>::make(access, j->left(), CurrentAccess::get().cast<const LateralSubquery>(j->right()->with_new_plan(dedup_right(j->left(), j->right()->plan()))), j->join_type(), j->condition()); }(); });
        if (const auto *j = dynamic_cast<const AsOfJoin *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); j && !j->duplicate_resolved() && no_missing_input(j->right()))
            return copied(p, [&]() -> Plan { return [&] { auto access = CurrentAccess::get(); return NodeFactory<AsOfJoin>::make(access, j->left(), dedup_right(j->left(), j->right()), j->as_of_condition(), j->condition(), j->join_type(), j->order_expression(), j->tolerance_assertion()); }(); });
        if (const auto *i = dynamic_cast<const Intersect *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); i && !i->duplicate_resolved() && no_missing_input(i->right()))
            return copied(p, [&]() -> Plan { return [&] { auto access = CurrentAccess::get(); return NodeFactory<Intersect>::make(access, i->left(), dedup_right(i->left(), i->right()), i->is_all(), i->options()); }(); });
        if (const auto *e = dynamic_cast<const Except *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); e && !e->duplicate_resolved() && no_missing_input(e->right()))
            return copied(p, [&]() -> Plan { return [&] { auto access = CurrentAccess::get(); return NodeFactory<Except>::make(access, e->left(), dedup_right(e->left(), e->right()), e->is_all(), e->options()); }(); });
        if (const auto *u = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); u && !u->by_name() && !u->duplicate_resolved()) {
            LogicalPlan::Children tail;
            const auto union_children = u->children();
            for (size_t index = union_children.size(); index > 0; --index) {
                const auto previous = union_children[index - 1];
                for (auto &child : tail) if (!previous->output_set().intersect(child->output_set()).empty()) {
                    Names project; for (const auto &a : child->output()) project.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, a, a->name()); }());
                    child = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(project), child); }();
                }
                tail.insert(tail.begin(), previous);
            }
            return copied(p, [&]() -> Plan { return [&] { auto access = CurrentAccess::get(); return NodeFactory<Union>::make(access, tail, u->by_name(), u->allow_missing_col(), u->options()); }(); });
        }
        if (const auto merge = CurrentAccess::get().cast<const MergeIntoTable>(p);
                merge && !merge->duplicate_resolved() && no_missing_input(merge->source_table()))
            return merge->with_new_children({merge->target_table(), dedup_right(merge->target_table(), merge->source_table())});
        return p;
    });
}
} // namespace lemo::catalyst
