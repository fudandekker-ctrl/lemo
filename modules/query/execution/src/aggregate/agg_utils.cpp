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
#include "lemo/execution/aggregate/agg_utils.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include <unordered_map>
#include "lemo/execution/spark_planner_backend.hpp"
namespace lemo::execution::aggregate {
namespace {
namespace c = catalyst;
using Names = AggUtils::NamedList;
using Aggregates = AggUtils::AggregateList;
Names attributes(const Names &expressions) {
    Names result;
    for (const auto &expr : expressions) result.push_back(expr->to_attribute());
    return result;
}
SparkPlan::Expressions expressions(const Names &names) { return {names.begin(), names.end()}; }
Aggregates with_mode(const Aggregates &expressions, c::AggregateMode mode) {
    auto access = c::CurrentAccess::get();
    Aggregates result;
    for (const auto &expr : expressions) result.push_back(c::NodeFactory<c::AggregateExpression>::make(access,
        expr->aggregate_function(), mode, expr->is_distinct(), expr->filter(), expr->result_id()));
    return result;
}
SparkPlan::Attributes result_attributes(const Aggregates &expressions) {
    SparkPlan::Attributes result;
    for (const auto &expr : expressions) result.push_back(expr->result_attribute());
    return result;
}
SparkPlan::Attributes buffer_attributes(const Aggregates &expressions) {
    SparkPlan::Attributes result;
    for (const auto &expr : expressions) {
        const auto attributes = expr->aggregate_function()->agg_buffer_attributes();
        result.insert(result.end(), attributes.begin(), attributes.end());
    }
    return result;
}
void append_input_buffers(Names &result, const Aggregates &expressions) {
    for (const auto &expr : expressions) {
        const auto attributes = expr->aggregate_function()->input_agg_buffer_attributes();
        result.insert(result.end(), attributes.begin(), attributes.end());
    }
}
void require_non_session_groups(const Names &groups) {
    for (const auto &expr : groups) if (expr->metadata().contains("spark.sessionWindow"))
        throw std::logic_error("AggUtils requires session-window UpdatingSessions/MergingSessions planning support");
}
}
AggUtils::AggUtils(PlanningBorrow<const SparkPlannerBackend> backend, bool state_aggregates)
    : backend_(backend), state_aggregates_(state_aggregates) {
    if (!backend_) throw std::invalid_argument("AggUtils requires an explicit native aggregate node factory");
}
SparkPlan::Ptr AggUtils::create_aggregate(AggregateExecRequest request) const {
    auto access = c::CurrentAccess::get();
    for (auto &expr : request.aggregate_expressions) {
        if (expr->filter() && expr->mode() != c::AggregateMode::Partial && expr->mode() != c::AggregateMode::Complete)
            expr = c::NodeFactory<c::AggregateExpression>::make(access, expr->aggregate_function(), expr->mode(), expr->is_distinct(),
                std::nullopt, expr->result_id());
    }
    auto result = backend_->make_aggregate(std::move(request));
    if (!result) throw std::logic_error("Aggregate node factory returned no physical plan");
    return result;
}
std::vector<SparkPlan::Ptr> AggUtils::plan_aggregate_without_distinct(const NamedList &groups, const AggregateList &aggregates,
    const NamedList &results, SparkPlan::Ptr child) const {
    require_non_session_groups(groups);
    if (!state_aggregates_ && !aggregates.empty()) {
        const auto complete = with_mode(aggregates, c::AggregateMode::Complete);
        return {create_aggregate({expressions(groups), false, std::nullopt, groups, complete,
            result_attributes(complete), 0, results, std::move(child)})};
    }
    const auto grouping_attributes = attributes(groups);
    const auto partial = with_mode(aggregates, c::AggregateMode::Partial);
    Names partial_results = grouping_attributes;
    append_input_buffers(partial_results, partial);
    auto partial_node = create_aggregate({std::nullopt, false, std::nullopt, groups, partial, buffer_attributes(partial),
        0, partial_results, std::move(child)});
    // No session marker: source mayAppendMergingSessionExec returns partial unchanged.
    const auto final = with_mode(aggregates, c::AggregateMode::Final);
    return {create_aggregate({expressions(grouping_attributes), false, std::nullopt, grouping_attributes, final,
        result_attributes(final), static_cast<int32_t>(groups.size()), results, std::move(partial_node)})};
}
std::vector<SparkPlan::Ptr> AggUtils::plan_aggregate_with_one_distinct(const NamedList &groups,
    const AggregateList &with_distinct, const AggregateList &without_distinct,
    const SparkPlan::Expressions &distinct_expressions, const NamedList &named_distinct,
    const NamedList &results, SparkPlan::Ptr child) const {
    auto access = c::CurrentAccess::get();
    require_non_session_groups(groups);
    // Source's attribute lookup is a zip of these two equally sized sequences.
    if (distinct_expressions.size() != named_distinct.size())
        throw std::invalid_argument("Distinct expressions and attributes must have equal lengths");
    // These are optimizer/strategy preconditions in the source call chain.
    // Until RewriteDistinctAggregates is wired, fail explicitly rather than
    // silently dropping DISTINCT filters or mishandling empty global input.
    for (const auto &expr : with_distinct) {
        if (!expr->is_distinct()) throw std::invalid_argument("Non-distinct aggregate is found in functionsWithDistinct at planAggregateWithOneDistinct");
        if (expr->filter() || (groups.empty() && std::all_of(expr->aggregate_function()->children().begin(),
            expr->aggregate_function()->children().end(), [](const auto &child) { return child->foldable(); })))
            throw std::logic_error("RewriteDistinctAggregates is required before this DISTINCT aggregation");
    }
    const auto distinct_attributes = attributes(named_distinct);
    const auto grouping_attributes = attributes(groups);
    Names expanded_groups = groups;
    expanded_groups.insert(expanded_groups.end(), named_distinct.begin(), named_distinct.end());
    Names expanded_attributes = grouping_attributes;
    expanded_attributes.insert(expanded_attributes.end(), distinct_attributes.begin(), distinct_attributes.end());
    const auto partial = with_mode(without_distinct, c::AggregateMode::Partial);
    Names partial_results = expanded_attributes;
    append_input_buffers(partial_results, partial);
    auto partial_node = create_aggregate({std::nullopt, false, std::nullopt, expanded_groups, partial, result_attributes(partial),
        0, partial_results, std::move(child)});
    const auto partial_merge = with_mode(without_distinct, c::AggregateMode::PartialMerge);
    Names merge_results = expanded_attributes;
    append_input_buffers(merge_results, partial_merge);
    auto merge_node = create_aggregate({expressions(expanded_attributes), false, std::nullopt, expanded_attributes, partial_merge,
        result_attributes(partial_merge), static_cast<int32_t>(expanded_attributes.size()), merge_results, std::move(partial_node)});
    std::unordered_map<c::Expression::Ptr, PlanningBorrow<const c::NamedExpression>, c::ExpressionHash, c::StructuralExpressionEquals> lookup;
    for (size_t index = 0; index < distinct_expressions.size(); ++index)
        lookup[distinct_expressions[index]->canonicalized()] = distinct_attributes[index];
    std::vector<PlanningBorrow<const c::AggregateFunction>> rewritten_functions;
    for (const auto &expr : with_distinct) {
        auto rewritten = expr->aggregate_function()->transform_down([&](const c::Expression::Ptr &e) -> std::optional<c::Expression::Ptr> {
            const auto found = lookup.find(e->canonicalized());
            return found == lookup.end() ? std::nullopt : std::optional<c::Expression::Ptr>(found->second);
        });
        auto function = c::CurrentAccess::get().cast<const c::AggregateFunction>(rewritten);
        if (!function) throw std::logic_error("DISTINCT rewrite lost its AggregateFunction root");
        rewritten_functions.push_back(std::move(function));
    }
    const auto merge = with_mode(without_distinct, c::AggregateMode::PartialMerge);
    auto partial_distinct_expressions = merge;
    auto partial_distinct_attributes = result_attributes(merge);
    Aggregates distinct_partial;
    for (size_t index = 0; index < rewritten_functions.size(); ++index) {
        // Fresh resultId per source AggregateExpression(...) construction;
        // aggregateAttributes deliberately refer to the original DISTINCT result.
        auto expr = c::NodeFactory<c::AggregateExpression>::make(access, rewritten_functions[index], c::AggregateMode::Partial, true);
        distinct_partial.push_back(expr);
        partial_distinct_expressions.push_back(expr);
        partial_distinct_attributes.push_back(with_distinct[index]->result_attribute());
    }
    Names distinct_partial_results = grouping_attributes;
    append_input_buffers(distinct_partial_results, merge);
    append_input_buffers(distinct_partial_results, distinct_partial);
    auto distinct_node = create_aggregate({std::nullopt, false, std::nullopt, grouping_attributes, partial_distinct_expressions,
        partial_distinct_attributes, static_cast<int32_t>(expanded_attributes.size()), distinct_partial_results, std::move(merge_node)});
    auto final = with_mode(without_distinct, c::AggregateMode::Final);
    auto final_attributes = result_attributes(final);
    for (size_t index = 0; index < rewritten_functions.size(); ++index) {
        final.push_back(c::NodeFactory<c::AggregateExpression>::make(access, rewritten_functions[index], c::AggregateMode::Final, true));
        final_attributes.push_back(with_distinct[index]->result_attribute());
    }
    return {create_aggregate({expressions(grouping_attributes), false, std::nullopt, grouping_attributes, final, final_attributes,
        static_cast<int32_t>(grouping_attributes.size()), results, std::move(distinct_node)})};
}
} // namespace lemo::execution::aggregate
