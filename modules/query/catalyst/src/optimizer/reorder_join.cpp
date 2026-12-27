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
#include "lemo/catalyst/optimizer/reorder_join.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <algorithm>
namespace lemo::catalyst {
namespace {
std::optional<Expression::Ptr> and_conditions(const Expression::Children &conditions) {
    if (conditions.empty()) return {};
    auto result = conditions.front();
    for (size_t i = 1; i < conditions.size(); ++i) result = [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, result, conditions[i]); }();
    return result;
}

// Prefer selective inputs before a range join or a large composite join.
// This orders candidates only. It never assumes a lookup has unique keys.
void prefer_filtered_inputs(ExtractFiltersAndInnerJoins::Result &original,
        const StarSchemaDetectionOptions &options, bool (*eligible)(const Expression::Ptr &)) {
    // After predicate pushdown, ColumnPruning can separate consecutive joins.
    // Follow CostBasedJoinReorder.extractInnerJoins through attribute-only
    // Projects on the left spine. Keep the original tree unless we reorder.
    auto candidate = original;
    auto &inputs = candidate.inputs;
    auto &conditions = candidate.conditions;
    auto access = CurrentAccess::get();
    while (const auto project = access.cast<const Project>(inputs.front().first)) {
        const auto join = access.cast<const Join>(project->child());
        if (!join || !join->condition() || !(join->hint() == JoinHint::NONE) ||
            !access.cast<const Inner>(join->join_type()) || !access.cast<const Inner>(inputs.front().second)) break;
        for (const auto &field : project->project_list())
            if (!access.cast<const AttributeReference>(field)) return;
        auto prefix = ExtractFiltersAndInnerJoins::flatten_join(join);
        inputs.erase(inputs.begin());
        inputs.insert(inputs.begin(), prefix.inputs.begin(), prefix.inputs.end());
        conditions.insert(conditions.begin(), prefix.conditions.begin(), prefix.conditions.end());
    }
    if (inputs.size() <= 2 || !std::all_of(conditions.begin(), conditions.end(), [eligible](const auto &predicate) {
            return predicate->deterministic() && !predicate->throwable() && eligible(predicate);
        })) return;
    const auto left = inputs.front().first->output_set();
    const auto column = [&](Expression::Ptr expression, bool allow_widening) {
        if (allow_widening) {
            if (const auto cast = access.cast<const Cast>(expression)) {
                const auto binding = cast->native_binding();
                if (binding && binding->safe_numeric_widening) expression = cast->child();
            }
        }
        return access.cast<const AttributeReference>(expression);
    };
    const auto connects = [&](const Expression::Ptr &condition, const AttributeSet &right, bool range) {
        const auto comparison = access.cast<const BinaryComparison>(condition);
        if (!comparison) return false;
        const auto a = column(comparison->left(), range);
        const auto b = column(comparison->right(), range);
        return a && b && ((left.contains(*a) && right.contains(*b)) ||
                          (left.contains(*b) && right.contains(*a)));
    };
    const auto right = inputs[1].first->output_set();
    AttributeSet left_keys, right_keys;
    bool range = false;
    for (const auto &condition : conditions) {
        if (access.cast<const EqualTo>(condition) && connects(condition, right, false)) {
            const auto refs = condition->references();
            left_keys = left_keys.united(refs.intersect(left));
            right_keys = right_keys.united(refs.intersect(right));
        }
        if ((access.cast<const LessThan>(condition) || access.cast<const GreaterThan>(condition) ||
             access.cast<const LessThanOrEqual>(condition) || access.cast<const GreaterThanOrEqual>(condition)) &&
            connects(condition, right, true)) range = true;
    }
    if (left_keys.empty() || (!range && (left_keys.size() < 2 || right_keys.size() < 2))) return;
    AttributeSet seen;
    for (size_t i = 0; i < inputs.size(); ++i) {
        const auto &item = inputs[i];
        if (!access.cast<const Inner>(item.second)) return;
        const auto base = NodeWithOnlyDeterministicProjectAndFilter::unapply(item.first);
        // An intervening grouped input stays opaque. Its source rows
        // are not a cardinality estimate for the groups.
        if (!access.cast<const LeafNode>(base) &&
            (range || i < 2 || !access.cast<const Aggregate>(base) || !item.first->deterministic())) return;
        const auto output = item.first->output_set();
        if (!seen.intersect(output).empty()) return;
        seen = seen.united(output);
    }

    const auto rows = [&](const LogicalPlan::Ptr &plan) {
        return NodeWithOnlyDeterministicProjectAndFilter::unapply(plan)->stats(options.statistics).row_count;
    };
    const auto first = rows(inputs[0].first), second = rows(inputs[1].first);
    if (!first || !second || *first <= 0 || *second <= 0) return;
    if (range ? *second <= *first : *first <= *second) return;
    const auto physical = NodeFactory<PhysicalOperation>::make(access, options.collapse_project);
    const auto selective = [&](const Expression::Ptr &predicate) {
        return !access.cast<const IsNotNull>(predicate) && !predicate->references().empty();
    };
    const auto preferred = [&](const ReorderJoin::Input &item) {
        const auto output = item.first->output_set();
        bool connected = false, filtered = false;
        for (const auto &condition : conditions) {
            const auto refs = condition->references();
            if (refs.subset_of(output)) {
                if (selective(condition)) filtered = true;
            } else if (!refs.intersect(output).empty()) {
                const bool edge = access.cast<const EqualTo>(condition) && connects(condition, output, false);
                // Move only an independent lookup with a single shared edge.
                if (!range && (connected || !edge || refs.intersect(left_keys).empty())) return false;
                connected |= edge;
            }
        }
        if (!connected || !access.cast<const LeafNode>(NodeWithOnlyDeterministicProjectAndFilter::unapply(item.first)))
            return false;
        const auto count = rows(item.first);
        if (!count || *count >= *first || (!range && (*count <= 0 || *count >= *second))) return false;
        const auto operation = physical->unapply(item.first);
        return filtered || (operation && std::any_of(operation->filters.begin(), operation->filters.end(), selective));
    };
    if (range) {
        if (std::stable_partition(inputs.begin() + 1, inputs.end(), preferred) == inputs.begin() + 1) return;
    } else {
        // Filter the leading side on a shared key before repartitioning
        // the pair. Keep the relative order of all remaining inputs.
        const auto lookup = std::find_if(inputs.begin() + 2, inputs.end(), preferred);
        if (lookup == inputs.end()) return;
        std::rotate(inputs.begin() + 1, lookup, lookup + 1);
    }
    original = std::move(candidate);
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
            JoinType::Ptr type = dynamic_cast<const Inner *>([&] { const auto planning_checked_borrow = input[0].second; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) &&
                dynamic_cast<const Inner *>([&] { const auto planning_checked_borrow = input[1].second; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ? JoinType::Ptr([&] { auto access = CurrentAccess::get(); return NodeFactory<Inner>::make(access); }()) :
                JoinType::Ptr([&] { auto access = CurrentAccess::get(); return NodeFactory<Cross>::make(access); }());
            auto joined = [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, input[0].first, input[1].first, type, and_conditions(join_conditions), JoinHint::NONE); }();
            if (others.empty()) return joined;
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, *and_conditions(others), joined); }();
        }
        const auto left = input.front().first;
        const auto left_output = left->output_set();
        std::vector<AttributeSet> references;
        references.reserve(conditions.size());
        for (const auto &condition : conditions) references.push_back(condition->references());
        // R subsetOf (L union C) iff (R minus L) subsetOf C. Compute the
        // missing references once per predicate instead of building a wide
        // union per candidate. Empty predicates still connect every pair.
        std::vector<AttributeSet> missing;
        missing.reserve(references.size());
        for (const auto &refs : references) missing.push_back(refs.difference(left_output));

        size_t chosen = 1;
        for (size_t i = 1; i < input.size(); ++i) {
            const auto right_output = input[i].first->output_set();
            bool found = false;
            for (size_t j = 0; j < references.size(); ++j) {
                const auto &refs = references[j];
                if (!refs.empty() && (missing[j].empty() || refs.subset_of(right_output))) continue;
                if (missing[j].subset_of(right_output)) {
                    found = true;
                    break;
                }
            }
            if (found) {
                chosen = i;
                break;
            }
        }
        const auto right = input[chosen].first;
        const auto right_output = right->output_set();
        Expression::Children join_conditions, others;
        for (size_t i = 0; i < conditions.size(); ++i) {
            const auto &condition = conditions[i];
            (missing[i].subset_of(right_output) && can_evaluate_within_join(condition) ? join_conditions : others)
                .push_back(condition);
        }
        auto joined = [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, left, right, input[chosen].second, and_conditions(join_conditions), JoinHint::NONE); }();
        std::vector<Input> next{{joined, [&] { auto access = CurrentAccess::get(); return NodeFactory<Inner>::make(access); }()}};
        for (size_t i = 1; i < input.size(); ++i) if ([&] { const auto planning_checked_borrow = input[i].first; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }() != [&] { const auto planning_checked_borrow = right; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) next.push_back(input[i]);
        input = std::move(next);
        conditions = std::move(others);
    }
}
LogicalPlan::Ptr ReorderJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ReorderJoin plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::INNER_LIKE_JOIN);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        auto extracted = ExtractFiltersAndInnerJoins::unapply(node);
        if (!extracted || extracted->inputs.size() < 2 || extracted->conditions.empty()) return {};
        const auto options = options_value();
        if (options.star_schema.statistics.cbo_enabled)
            prefer_filtered_inputs(*extracted, options.star_schema, can_evaluate_within_join);
        if (extracted->inputs.size() <= 2) return {};
        auto input = extracted->inputs;
        if (options.star_schema_detection && !options.star_schema.statistics.cbo_enabled) {
            const auto star = [&] { auto access = CurrentAccess::get(); return NodeFactory<StarSchemaDetection>::make(access, options_value().star_schema); }()->reorder_star_joins(input, extracted->conditions);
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
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(output.begin(), output.end()), reordered); }();
    });
}
} // namespace lemo::catalyst
