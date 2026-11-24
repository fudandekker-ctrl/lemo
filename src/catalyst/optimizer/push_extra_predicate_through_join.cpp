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
#include "cspark/catalyst/optimizer/push_extra_predicate_through_join.hpp"
namespace cspark::catalyst {
namespace {
const TreeNodeTag<Expression::Ptr> processed_join_condition{"processedJoinCondition"};
}
bool PushExtraPredicateThroughJoin::can_push_through(const JoinType::Ptr &type) {
    return CurrentAccess::get().cast<const InnerLike>(type) || CurrentAccess::get().cast<const LeftSemi>(type) ||
        CurrentAccess::get().cast<const RightOuter>(type) || CurrentAccess::get().cast<const LeftOuter>(type) ||
        CurrentAccess::get().cast<const LeftAnti>(type) || CurrentAccess::get().cast<const ExistenceJoin>(type);
}
LogicalPlan::Ptr PushExtraPredicateThroughJoin::filtered(const Expression::Children &conditions, const Ptr &child) const {
    if (conditions.empty()) return child;
    auto condition = conditions.front();
    for (size_t i = 1; i < conditions.size(); ++i) condition = [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, condition, conditions[i], options_value()); }();
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, condition, child); }();
}
LogicalPlan::Ptr PushExtraPredicateThroughJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null PushExtraPredicateThroughJoin plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::JOIN);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto join = CurrentAccess::get().cast<const Join>(node);
        if (!join || !join->condition() || !can_push_through(join->join_type())) return {};
        const auto condition = *join->condition();
        const auto processed = join->get_tag_value(processed_join_condition);
        if (processed && (*processed)->semantic_equals(*condition)) return node;
        std::optional<Expression::Children> left_conditions, right_conditions;
        const auto left_output = join->left()->output_set(), right_output = join->right()->output_set();
        Expression::Children candidates;
        for (const auto &predicate : split_conjunctive_predicates(condition)) {
            if (!predicate->deterministic()) continue;
            const auto refs = predicate->references();
            if (!refs.empty() && !refs.subset_of(left_output) && !refs.subset_of(right_output)) candidates.push_back(predicate);
        }
        // Match source lazy values: an unused preserved-side extraction must
        // not be forced merely to construct the non-preserved child.
        auto left_extra = [&]() -> const Expression::Children & {
            if (!left_conditions) {
                left_conditions.emplace();
                for (const auto &predicate : candidates)
                    if (const auto extra = extract_predicates_within_output_set(predicate, left_output, options_value())) left_conditions->push_back(*extra);
            }
            return *left_conditions;
        };
        auto right_extra = [&]() -> const Expression::Children & {
            if (!right_conditions) {
                right_conditions.emplace();
                for (const auto &predicate : candidates)
                    if (const auto extra = extract_predicates_within_output_set(predicate, right_output, options_value())) right_conditions->push_back(*extra);
            }
            return *right_conditions;
        };
        if (left_extra().empty() && right_extra().empty()) return node;
        const auto &type = join->join_type();
        Ptr left = join->left(), right = join->right();
        if (CurrentAccess::get().cast<const InnerLike>(type) || CurrentAccess::get().cast<const LeftSemi>(type)) {
            left = filtered(left_extra(), left);
            right = filtered(right_extra(), right);
        } else if (CurrentAccess::get().cast<const RightOuter>(type)) {
            left = filtered(left_extra(), left);
        } else if (CurrentAccess::get().cast<const LeftOuter>(type) || CurrentAccess::get().cast<const LeftAnti>(type) ||
                   CurrentAccess::get().cast<const ExistenceJoin>(type)) {
            right = filtered(right_extra(), right);
        } else {
            throw std::logic_error("Unexpected join type: " + type->to_string());
        }
        auto replacement = [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, left, right, type, join->condition(), join->hint()); }();
        replacement->set_tag_value(processed_join_condition, condition);
        return replacement;
    });
}
} // namespace cspark::catalyst
