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
#include "lemo/catalyst/optimizer/push_down_left_semi_anti_join.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include <algorithm>

namespace lemo::catalyst {
namespace {
bool left_semi_or_anti(const Join &join) {
    return dynamic_cast<const LeftSemi *>([&] { const auto planning_checked_borrow = join.join_type(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const LeftAnti *>([&] { const auto planning_checked_borrow = join.join_type(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
}
auto join_with_left(const Join &join, LogicalPlan::Ptr left, std::optional<Expression::Ptr> condition) {
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, std::move(left), join.right(), join.join_type(), std::move(condition), join.hint()); }();
}
bool deterministic_fields(const std::vector<LogicalPlan::Named> &fields) {
    return std::all_of(fields.begin(), fields.end(), [](const auto &e) { return e->deterministic(); });
}
bool no_correlated_scalar(const std::vector<LogicalPlan::Named> &fields) {
    return std::none_of(fields.begin(), fields.end(), [](const auto &e) {
        return ScalarSubquery::has_correlated_scalar_subquery(*e);
    });
}
}
bool PushDownLeftSemiAntiJoin::can_push_through_condition(const LogicalPlan::Children &plans,
    const std::optional<Expression::Ptr> &condition, const LogicalPlan &right) {
    AttributeSet attributes;
    for (const auto &plan : plans) attributes = attributes.united(plan->output_set());
    return !condition || (*condition)->references().intersect(right.output_set()).intersect(attributes).empty();
}
Expression::Ptr PushDownLeftSemiAntiJoin::conjunction(const Expression::Children &predicates) const {
    if (predicates.empty()) throw std::logic_error("empty semi/anti predicate reduction");
    auto result = predicates.front();
    for (size_t i = 1; i < predicates.size(); ++i) result = [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, result, predicates[i], options_value().conjunction); }();
    return result;
}
LogicalPlan::Ptr PushDownLeftSemiAntiJoin::push_down_join(const PlanningBorrow<const Join> &join,
    const std::function<bool(const Expression::Ptr &)> &can_push,
    const std::function<Expression::Ptr(const Expression::Children &)> &make_condition) const {
    const auto &left = join->left();
    if (left->children().size() != 1) throw std::logic_error("semi/anti pushdown requires exactly one left child");
    if (!join->condition()) return left->with_new_children({join_with_left(*join, left->children().front(), {})});
    Expression::Children push_down, stay_up;
    for (const auto &predicate : split_conjunctive_predicates(*join->condition()))
        (can_push(predicate) ? push_down : stay_up).push_back(predicate);
    const bool refers_right = !AttributeSet::from_expressions(stay_up).intersect(join->right()->output_set()).empty();
    if (push_down.empty() || refers_right) return join;
    const auto new_plan = left->with_new_children({join_with_left(*join, left->children().front(), make_condition(push_down))});
    if (stay_up.empty()) return new_plan;
    if (dynamic_cast<const LeftSemi *>([&] { const auto planning_checked_borrow = join->join_type(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, conjunction(stay_up), new_plan); }();
    return join; // Partial anti-condition movement would change NOT EXISTS semantics.
}
LogicalPlan::Ptr PushDownLeftSemiAntiJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null PushDownLeftSemiAntiJoin plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::LEFT_SEMI_OR_ANTI_JOIN);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto join = CurrentAccess::get().cast<const Join>(node);
        if (!join || !left_semi_or_anti(*join)) return {};
        const auto &right = join->right(); const auto &condition = join->condition();
        if (const auto project = CurrentAccess::get().cast<const Project>(join->left())) {
            if (deterministic_fields(project->project_list().to_vector()) && no_correlated_scalar(project->project_list().to_vector()) &&
                    can_push_through_condition({project->child()}, condition, *right)) {
                if (!condition) return project->with_new_children({join_with_left(*join, project->child(), {})});
                const auto aliases = get_alias_map(*project);
                for (const auto &entry : aliases.iterator()) if (!entry.second->child()->children().empty()) return node;
                const auto rewritten = aliases.size() ? replace_alias(*condition, aliases) : *condition;
                return project->with_new_children({join_with_left(*join, project->child(), rewritten)});
            }
        }
        if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(join->left())) {
            if (deterministic_fields(aggregate->aggregate_expressions()) && !aggregate->grouping_expressions().empty() &&
                    no_correlated_scalar(aggregate->aggregate_expressions()) &&
                    can_push_through_condition(aggregate->children().to_vector(), condition, *right) &&
                    JoinSelectionHelper::can_plan_as_broadcast_hash_join(*join, options_value().join_selection,
                        options_value().default_literal, options_value().hash_key_support)) {
                const auto aliases = get_alias_map(*aggregate);
                const auto valid = aggregate->child()->output_set().united(right->output_set());
                return push_down_join(join, [&](const auto &predicate) {
                    const auto replaced = replace_alias(predicate, aliases);
                    return !predicate->references().empty() && replaced->references().subset_of(valid);
                }, [&](const auto &predicates) { return replace_alias(conjunction(predicates), aliases); });
            }
        }
        if (const auto window = CurrentAccess::get().cast<const Window>(join->left())) {
            if ([&] { const auto planning_range_0 = window->partition_spec(); return std::all_of(planning_range_0.begin(), planning_range_0.end(),
                    [](const auto &e) { return dynamic_cast<const AttributeReference *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) != nullptr; }); }()) {
                const auto valid = AttributeSet::from_expressions(window->partition_spec()).united(right->output_set());
                return push_down_join(join, [&](const auto &predicate) { return predicate->references().subset_of(valid); },
                    [&](const auto &predicates) { return conjunction(predicates); });
            }
        }
        if (const auto union_plan = CurrentAccess::get().cast<const Union>(join->left())) {
            if (can_push_through_condition(union_plan->children().to_vector(), condition, *right) &&
                (!condition || (*condition)->references().intersect(union_plan->incompatible_pushdown_attributes()).empty())) {
                LogicalPlan::Children children;
                if (!condition) {
                    for (const auto &child : union_plan->children()) children.push_back(join_with_left(*join, child, {}));
                } else {
                    const auto output = union_plan->output();
                    for (const auto &child : union_plan->children()) {
                        const auto child_output = child->output();
                        const auto rewritten = (*condition)->transform([&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
                            for (size_t i = 0; i < output.size(); ++i)
                                if (output[i]->semantic_equals(*expression)) return child_output.at(i);
                            return {};
                        });
                        if (!rewritten->references().subset_of(child->output_set().united(right->output_set())))
                            throw std::logic_error("rewritten Union semi/anti predicate escapes branch inputs");
                        children.push_back(join_with_left(*join, child, rewritten));
                    }
                }
                return union_plan->with_new_children(std::move(children));
            }
        }
        if (const auto unary = CurrentAccess::get().cast<const UnaryNode>(join->left());
                unary && PushPredicateThroughNonJoin::can_push_through(*unary)) {
            const auto expressions = unary->expressions().to_vector();
            if (std::all_of(expressions.begin(), expressions.end(), [](const auto &e) { return e->deterministic(); })) {
                const auto valid = unary->child()->output_set().united(right->output_set());
                return push_down_join(join, [&](const auto &predicate) { return predicate->references().subset_of(valid); },
                    [&](const auto &predicates) { return conjunction(predicates); });
            }
        }
        return {};
    });
}
PushLeftSemiLeftAntiThroughJoin::PushdownDirection PushLeftSemiLeftAntiThroughJoin::push_to(
    const Join &left_child, const LogicalPlan &right_child, const std::optional<Expression::Ptr> &condition) {
    if (condition) {
        const auto left_valid = left_child.left()->output_set().united(right_child.output_set());
        const auto right_valid = left_child.right()->output_set().united(right_child.output_set());
        Expression::Children left, rest, right, common;
        for (const auto &predicate : split_conjunctive_predicates(*condition))
            (predicate->references().subset_of(left_valid) ? left : rest).push_back(predicate);
        for (const auto &predicate : rest)
            (predicate->references().subset_of(right_valid) ? right : common).push_back(predicate);
        if (rest.empty() && !left.empty()) return PushdownDirection::ToLeftBranch;
        if (left.empty() && !right.empty() && common.empty()) return PushdownDirection::ToRightBranch;
        return PushdownDirection::None;
    }
    if (dynamic_cast<const InnerLike *>([&] { const auto planning_checked_borrow = left_child.join_type(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const LeftOuter *>([&] { const auto planning_checked_borrow = left_child.join_type(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
        return PushdownDirection::ToLeftBranch;
    if (dynamic_cast<const RightOuter *>([&] { const auto planning_checked_borrow = left_child.join_type(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return PushdownDirection::ToRightBranch;
    return PushdownDirection::None;
}
LogicalPlan::Ptr PushLeftSemiLeftAntiThroughJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null PushLeftSemiLeftAntiThroughJoin plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::LEFT_SEMI_OR_ANTI_JOIN);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto parent = CurrentAccess::get().cast<const Join>(node);
        if (!parent || !left_semi_or_anti(*parent)) return {};
        const auto child = CurrentAccess::get().cast<const Join>(parent->left());
        if (!child) return {};
        const auto &type = child->join_type();
        const bool inner = dynamic_cast<const Inner *>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const Cross *>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        const bool left_outer = dynamic_cast<const LeftOuter *>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) != nullptr;
        const bool right_outer = dynamic_cast<const RightOuter *>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) != nullptr;
        if (!inner && !left_outer && !right_outer) return {};
        const auto action = push_to(*child, *parent->right(), parent->condition());
        if (action == PushdownDirection::ToLeftBranch && (left_outer || inner))
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, join_with_left(*parent, child->left(), parent->condition()), child->right(),
                type, child->condition(), child->hint()); }();
        if (action == PushdownDirection::ToRightBranch && (right_outer || inner))
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, child->left(), join_with_left(*parent, child->right(), parent->condition()),
                type, child->condition(), child->hint()); }();
        return node;
    });
}
} // namespace lemo::catalyst
