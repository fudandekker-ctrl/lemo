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
// Fixed Spark 4.0.1 InferWindowGroupLimit.scala.
#include "cspark/catalyst/optimizer/infer_window_group_limit.hpp"
#include "cspark/catalyst/expressions/ranking_window_functions.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <cstring>
namespace cspark::catalyst {
namespace {
int32_t previous_integer(int32_t value) {
    // Scala Int subtraction wraps; avoid signed-overflow UB in C++.
    const uint32_t bits = static_cast<uint32_t>(value) - uint32_t{1};
    int32_t result;
    std::memcpy(&result, &bits, sizeof(result));
    return result;
}
}
InferWindowGroupLimit::GCArgs InferWindowGroupLimit::prepare(PlanningOwnerAccess &, InferWindowGroupLimitOptions options) {
    auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.InferWindowGroupLimit");
    if (options.threshold < -1) throw std::invalid_argument("The threshold of window group limit must be -1, 0 or positive integer.");
    return {std::move(rule_name), {options.threshold, options.top_k_sort_fallback_threshold}};
}
std::optional<int32_t> InferWindowGroupLimit::extract_limits(const Expression::Ptr &condition, const AttributePtr &attr) const {
    if (!condition || !attr) throw std::invalid_argument("InferWindowGroupLimit extract_limits requires condition and attribute");
    std::optional<int32_t> result;
    for (const auto &predicate : split_conjunctive_predicates(condition)) {
        const auto *comparison = dynamic_cast<const BinaryComparison *>(predicate.get());
        if (!comparison) continue;
        const bool equal = dynamic_cast<const EqualTo *>(comparison);
        const bool less = dynamic_cast<const LessThan *>(comparison);
        const bool greater = dynamic_cast<const GreaterThan *>(comparison);
        const bool less_equal = dynamic_cast<const LessThanOrEqual *>(comparison);
        const bool greater_equal = dynamic_cast<const GreaterThanOrEqual *>(comparison);
        std::optional<int32_t> limit;
        if ((equal || less || less_equal) && comparison->left()->semantic_equals(*attr)) {
            limit = IntegerLiteral::unapply(*comparison->right());
            if (limit && less) limit = previous_integer(*limit);
        }
        if (!limit && (equal || greater || greater_equal) && comparison->right()->semantic_equals(*attr)) {
            limit = IntegerLiteral::unapply(*comparison->left());
            if (limit && greater) limit = previous_integer(*limit);
        }
        if (limit && (!result || *limit < *result)) result = limit;
    }
    return result;
}
bool InferWindowGroupLimit::is_expanding_window(const NamedExpression::Ptr &named) {
    const auto *alias = dynamic_cast<const Alias *>(named.get());
    const auto *window = alias ? dynamic_cast<const WindowExpression *>(alias->child().get()) : nullptr;
    if (!window || dynamic_cast<const SizeBasedWindowFunction *>(window->window_function().get())) return false;
    const auto *frame = dynamic_cast<const SpecifiedWindowFrame *>(window->window_spec()->frame_specification().get());
    return frame && frame->frame_type() == RowFrame && dynamic_cast<const UnboundedPreceding *>(frame->lower().get()) &&
        dynamic_cast<const CurrentRow *>(frame->upper().get());
}
bool InferWindowGroupLimit::supports(const Expression::Ptr &function) {
    return dynamic_cast<const RowNumber *>(function.get()) || dynamic_cast<const Rank *>(function.get()) ||
        dynamic_cast<const DenseRank *>(function.get());
}
LogicalPlan::Ptr InferWindowGroupLimit::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null InferWindowGroupLimit plan");
    if (options_value().threshold == -1) return plan;
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_all_patterns({TreePattern::FILTER, TreePattern::WINDOW});
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto *filter = dynamic_cast<const Filter *>(node.get());
        const auto *window = filter ? dynamic_cast<const Window *>(filter->child().get()) : nullptr;
        if (!window || dynamic_cast<const WindowGroupLimit *>(window->child().get()) || window->order_spec().empty() ||
            !std::all_of(window->window_expressions().begin(), window->window_expressions().end(), is_expanding_window)) return {};
        using Candidate = std::pair<int32_t, Expression::Ptr>;
        std::vector<Candidate> row_numbers, others;
        for (const auto &named : window->window_expressions()) {
            const auto *alias = dynamic_cast<const Alias *>(named.get());
            const auto *expression = dynamic_cast<const WindowExpression *>(alias->child().get());
            if (!supports(expression->window_function())) continue;
            const auto limit = extract_limits(filter->condition(), alias->to_attribute());
            if (limit) (dynamic_cast<const RowNumber *>(expression->window_function().get()) ? row_numbers : others)
                .emplace_back(*limit, expression->window_function());
        }
        const auto &candidates = row_numbers.empty() ? others : row_numbers;
        if (candidates.empty()) return {};
        const auto &selected = *std::min_element(candidates.begin(), candidates.end(), [](const auto &left, const auto &right) {
            return left.first < right.first;
        });
        const int32_t limit = selected.first;
        const auto maximum = window->child()->max_rows();
        if (limit > options_value().threshold || (maximum && *maximum <= limit)) return {};
        if (limit <= 0) return std::make_shared<LocalRelation>(filter->output(), nullptr, filter->is_streaming());
        Ptr replacement;
        if (dynamic_cast<const RowNumber *>(selected.second.get()) && window->partition_spec().empty() &&
            limit < options_value().top_k_sort_fallback_threshold) {
            replacement = Limit::apply(std::make_shared<Literal>(duckdb::Value::INTEGER(limit)), filter->child());
        } else {
            auto bounded = std::make_shared<WindowGroupLimit>(window->partition_spec(), window->order_spec(), selected.second, limit, window->child());
            replacement = window->with_new_children({bounded});
        }
        return filter->with_new_children({replacement});
    });
}
} // namespace cspark::catalyst
