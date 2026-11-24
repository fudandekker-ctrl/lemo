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
#include "cspark/catalyst/optimizer/push_predicate_through_join.hpp"
namespace cspark::catalyst {
namespace {
Expression::Children appended(Expression::Children left, const Expression::Children &right) {
    left.insert(left.end(), right.begin(), right.end()); return left;
}
}
PushPredicateThroughJoin::Conditions PushPredicateThroughJoin::split(const Expression::Children &conditions,
    const LogicalPlan &left, const LogicalPlan &right) {
    Expression::Children candidates, stay_up, left_conditions, rest, right_conditions, common;
    // Each source Seq.partition is eager and complete before the next one.
    for (const auto &condition : conditions)
        (condition->deterministic() && !condition->throwable() ? candidates : stay_up).push_back(condition);
    for (const auto &condition : candidates)
        (condition->references().subset_of(left.output_set()) ? left_conditions : rest).push_back(condition);
    for (const auto &condition : rest)
        (condition->references().subset_of(right.output_set()) ? right_conditions : common).push_back(condition);
    return {std::move(left_conditions), std::move(right_conditions), appended(std::move(common), stay_up)};
}
bool PushPredicateThroughJoin::can_push_through(const JoinType::Ptr &type) {
    return CurrentAccess::get().cast<const InnerLike>(type) || CurrentAccess::get().cast<const LeftSemi>(type) ||
        CurrentAccess::get().cast<const RightOuter>(type) || CurrentAccess::get().cast<const LeftOuter>(type) ||
        CurrentAccess::get().cast<const LeftSingle>(type) || CurrentAccess::get().cast<const LeftAnti>(type) ||
        CurrentAccess::get().cast<const ExistenceJoin>(type);
}
std::optional<Expression::Ptr> PushPredicateThroughJoin::conjunction(const Expression::Children &conditions) const {
    if (conditions.empty()) return {};
    auto result = conditions.front();
    for (size_t i = 1; i < conditions.size(); ++i) result = [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, result, conditions[i], options_value()); }();
    return result;
}
LogicalPlan::Ptr PushPredicateThroughJoin::filtered(const Expression::Children &conditions, const Ptr &plan) const {
    if (const auto condition = conjunction(conditions)) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, *condition, plan); }();
    return plan;
}
std::optional<LogicalPlan::Ptr> PushPredicateThroughJoin::apply_locally(const Ptr &node) const {
    if (!node) throw std::invalid_argument("null local PushPredicateThroughJoin plan");
    if (const auto filter = CurrentAccess::get().cast<const Filter>(node)) {
        const auto join = CurrentAccess::get().cast<const Join>(filter->child());
        if (join && can_push_through(join->join_type())) {
            const auto parts = split(split_conjunctive_predicates(filter->condition()), *join->left(), *join->right());
            const auto &type = join->join_type();
            if (CurrentAccess::get().cast<const InnerLike>(type)) {
                const auto left = filtered(parts.left, join->left());
                const auto right = filtered(parts.right, join->right());
                Expression::Children new_join_conditions, others;
                for (const auto &condition : parts.common)
                    (can_evaluate_within_join(condition) && !condition->throwable() ? new_join_conditions : others).push_back(condition);
                // The existing ON is appended as one expression, not flattened.
                if (join->condition()) new_join_conditions.push_back(*join->condition());
                const auto joined = [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, left, right, type, conjunction(new_join_conditions), join->hint()); }();
                return filtered(others, joined);
            }
            if (CurrentAccess::get().cast<const RightOuter>(type)) {
                const auto right = filtered(parts.right, join->right());
                const auto joined = [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, join->left(), right, [&] { auto access = CurrentAccess::get(); return NodeFactory<RightOuter>::make(access); }(), join->condition(), join->hint()); }();
                return filtered(appended(parts.left, parts.common), joined);
            }
            if (CurrentAccess::get().cast<const LeftOuter>(type) || CurrentAccess::get().cast<const LeftSingle>(type) || LeftExistence::unapply(type)) {
                const auto left = filtered(parts.left, join->left());
                const auto joined = [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, left, join->right(), type, join->condition(), join->hint()); }();
                return filtered(appended(parts.right, parts.common), joined);
            }
            throw std::logic_error("Unexpected join type: " + type->to_string());
        }
    }
    if (const auto join = CurrentAccess::get().cast<const Join>(node)) {
        if (!can_push_through(join->join_type())) return {};
        const auto parts = split(join->condition() ? split_conjunctive_predicates(*join->condition()) : Expression::Children{},
            *join->left(), *join->right());
        const auto &type = join->join_type();
        if (CurrentAccess::get().cast<const InnerLike>(type) || CurrentAccess::get().cast<const LeftSemi>(type)) {
            const auto left = filtered(parts.left, join->left());
            const auto right = filtered(parts.right, join->right());
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, left, right, type, conjunction(parts.common), join->hint()); }();
        }
        if (CurrentAccess::get().cast<const RightOuter>(type)) {
            const auto left = filtered(parts.left, join->left());
            const auto condition = conjunction(appended(parts.right, parts.common));
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, left, join->right(), [&] { auto access = CurrentAccess::get(); return NodeFactory<RightOuter>::make(access); }(), condition, join->hint()); }();
        }
        if (CurrentAccess::get().cast<const LeftOuter>(type) || CurrentAccess::get().cast<const LeftAnti>(type) ||
            CurrentAccess::get().cast<const ExistenceJoin>(type)) {
            const auto right = filtered(parts.right, join->right());
            const auto condition = conjunction(appended(parts.left, parts.common));
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, join->left(), right, type, condition, join->hint()); }();
        }
        // The source runs split before this case, even though the ON is kept.
        if (CurrentAccess::get().cast<const LeftSingle>(type)) return node;
        throw std::logic_error("Unexpected join type: " + type->to_string());
    }
    return {};
}
LogicalPlan::Ptr PushPredicateThroughJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null PushPredicateThroughJoin plan");
    // Source uses transform (down), without a pruning ruleId.
    return plan->transform([&](const Ptr &node) { return apply_locally(node); });
}
} // namespace cspark::catalyst
