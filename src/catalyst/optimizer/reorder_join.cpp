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
#include "cspark/catalyst/optimizer/reorder_join.hpp"
namespace cspark::catalyst {
namespace {
std::optional<Expression::Ptr> and_conditions(const Expression::Children &conditions) {
    if (conditions.empty()) return {};
    auto result = conditions.front();
    for (size_t i = 1; i < conditions.size(); ++i) result = std::make_shared<And>(result, conditions[i]);
    return result;
}
}
LogicalPlan::Ptr ReorderJoin::create_ordered_join(std::vector<Input> input, Expression::Children conditions) {
    // Iterative C++ spelling of the source tail recursion; each iteration
    // repeats its precondition, including after reference-identical removal.
    for (;;) {
        if (input.size() < 2) throw std::logic_error("createOrderedJoin requires at least two inputs");
        if (input.size() == 2) {
            Expression::Children join_conditions, others;
            for (const auto &condition : conditions)
                (can_evaluate_within_join(condition) ? join_conditions : others).push_back(condition);
            JoinType::Ptr type = dynamic_cast<const Inner *>(input[0].second.get()) &&
                dynamic_cast<const Inner *>(input[1].second.get()) ? JoinType::Ptr(std::make_shared<Inner>()) :
                JoinType::Ptr(std::make_shared<Cross>());
            auto joined = std::make_shared<Join>(input[0].first, input[1].first, type, and_conditions(join_conditions), JoinHint::NONE);
            if (others.empty()) return joined;
            return std::make_shared<Filter>(*and_conditions(others), joined);
        }
        const auto left = input.front().first;
        size_t chosen = 1;
        for (size_t i = 1; i < input.size(); ++i) {
            const auto &right = input[i].first;
            const auto refs = left->output_set().united(right->output_set());
            Expression::Children not_left, not_right;
            for (const auto &condition : conditions)
                if (!( !condition->references().empty() && can_evaluate(condition, *left))) not_left.push_back(condition);
            for (const auto &condition : not_left)
                if (!( !condition->references().empty() && can_evaluate(condition, *right))) not_right.push_back(condition);
            bool found = false;
            for (const auto &condition : not_right) {
                if (condition->references().subset_of(refs)) { found = true; break; }
            }
            if (found) { chosen = i; break; }
        }
        const auto right = input[chosen].first;
        const auto refs = left->output_set().united(right->output_set());
        Expression::Children join_conditions, others;
        for (const auto &condition : conditions)
            (condition->references().subset_of(refs) && can_evaluate_within_join(condition) ? join_conditions : others).push_back(condition);
        auto joined = std::make_shared<Join>(left, right, input[chosen].second, and_conditions(join_conditions), JoinHint::NONE);
        std::vector<Input> next{{joined, std::make_shared<Inner>()}};
        for (size_t i = 1; i < input.size(); ++i) if (input[i].first.get() != right.get()) next.push_back(input[i]);
        input = std::move(next);
        conditions = std::move(others);
    }
}
LogicalPlan::Ptr ReorderJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ReorderJoin plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::INNER_LIKE_JOIN);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto extracted = ExtractFiltersAndInnerJoins::unapply(node);
        if (!extracted || extracted->inputs.size() <= 2 || extracted->conditions.empty()) return {};
        auto input = extracted->inputs;
        if (options_.star_schema_detection && !options_.star_schema.statistics.cbo_enabled) {
            const auto star = StarSchemaDetection(options_.star_schema).reorder_star_joins(input, extracted->conditions);
            if (!star.empty()) {
                std::vector<Input> remaining;
                for (const auto &item : input) {
                    bool found = false;
                    for (const auto &member : star) {
                        if (member.first->fast_equals(*item.first) && *member.second == *item.second) { found = true; break; }
                    }
                    if (!found) remaining.push_back(item);
                }
                input = star;
                input.insert(input.end(), remaining.begin(), remaining.end());
            }
        }
        auto reordered = create_ordered_join(std::move(input), extracted->conditions);
        if (node->same_output(*reordered)) return reordered;
        const auto output = node->output();
        return std::make_shared<Project>(Project::ProjectList(output.begin(), output.end()), reordered);
    });
}
} // namespace cspark::catalyst
