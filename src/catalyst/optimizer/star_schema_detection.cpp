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
#include "cspark/catalyst/optimizer/star_schema_detection.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include <algorithm>
#include <cmath>

namespace cspark::catalyst {
namespace {
struct TableAccessCardinality {
    LogicalPlan::Ptr plan;
    std::optional<BigInt> size;
};
auto base_leaf(const LogicalPlan::Ptr &plan) {
    return CurrentAccess::get().cast<const LeafNode>(NodeWithOnlyDeterministicProjectAndFilter::unapply(plan));
}
}
StarSchemaDetection::Plans StarSchemaDetection::find_star_joins(const Plans &input,
    const Expression::Children &conditions) const {
    if (input.size() < 2) return {};
    for (const auto &plan : input) {
        const auto leaf = base_leaf(plan);
        if (!leaf || !leaf->stats(options_value().statistics).row_count) return {};
    }
    std::vector<TableAccessCardinality> sorted;
    for (const auto &plan : input) {
        const auto size = get_table_access_cardinality(plan);
        if (size) sorted.push_back({plan, size});
    }
    std::stable_sort(sorted.begin(), sorted.end(), [](const auto &a, const auto &b) { return a.size > b.size; });
    if (sorted.empty()) return {};
    if (sorted.size() > 1 && sorted[1].size->convert_to<double>() >
        options_value().fact_table_ratio * sorted[0].size->convert_to<double>()) return {};
    const auto &fact = sorted.front().plan;
    Plans all_fact_joins;
    for (size_t i = 1; i < sorted.size(); ++i) {
        if (!find_join_conditions(fact, sorted[i].plan, conditions).empty()) all_fact_joins.push_back(sorted[i].plan);
    }
    Expression::Children all_fact_join_cond;
    for (const auto &plan : all_fact_joins) {
        auto predicates = find_join_conditions(fact, plan, conditions);
        all_fact_join_cond.insert(all_fact_join_cond.end(), predicates.begin(), predicates.end());
    }
    // Deliberately scan the complete allFactJoinCond for each dimension, as
    // upstream does; do not substitute a per-dimension condition map.
    for (const auto &dim : all_fact_joins) {
        bool available = false;
        for (const auto &predicate : all_fact_join_cond) {
            const auto *comparison = dynamic_cast<const BinaryComparison *>([&] { const auto planning_checked_borrow = predicate; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
            if (!comparison) continue;
            const auto lhs = CurrentAccess::get().cast<const AttributeReference>(comparison->left());
            const auto rhs = CurrentAccess::get().cast<const AttributeReference>(comparison->right());
            if (!lhs || !rhs) continue;
            const auto dim_col = dim->output_set().contains(*lhs) ? lhs : rhs;
            const auto fact_col = fact->output_set().contains(*lhs) ? lhs : rhs;
            if (has_statistics(dim_col, dim) && has_statistics(fact_col, fact)) { available = true; break; }
        }
        if (!available) return {};
    }
    Plans dimensions;
    for (const auto &dim : all_fact_joins) {
        for (const auto &predicate : all_fact_join_cond) {
            if (!dynamic_cast<const EqualTo *>([&] { const auto planning_checked_borrow = predicate; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !dynamic_cast<const EqualNullSafe *>([&] { const auto planning_checked_borrow = predicate; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) continue;
            const auto &comparison = static_cast<const BinaryComparison &>(*predicate);
            const auto lhs = CurrentAccess::get().cast<const AttributeReference>(comparison.left());
            const auto rhs = CurrentAccess::get().cast<const AttributeReference>(comparison.right());
            if (!lhs || !rhs) continue;
            const auto dim_col = dim->output_set().contains(*lhs) ? lhs : rhs;
            if (is_unique(dim_col, dim)) { dimensions.push_back(dim); break; }
        }
    }
    if (dimensions.size() < 2) return {};
    dimensions.insert(dimensions.begin(), fact);
    return dimensions;
}
bool StarSchemaDetection::is_unique(const AttributePtr &column, const LogicalPlan::Ptr &plan) const {
    const auto leaf = base_leaf(plan);
    if (!leaf) return false;
    const auto col = find_leaf_node_col(column, plan);
    if (!col || !leaf->output_set().contains(*col)) return false;
    const auto stats = leaf->stats(options_value().statistics);
    if (!stats.row_count || *stats.row_count < 0) return false;
    const auto col_stats = stats.attribute_stats.get(*col);
    if (!col_stats || !col_stats->has_count_stats() || *col_stats->null_count > 0) return false;
    // BigInt.toDouble occurs before division in Spark. Preserve IEEE zero/Inf
    // behavior instead of using the exact BigDecimal statistics ratio helper.
    const double rel_diff = std::abs(col_stats->distinct_count->convert_to<double>() /
        stats.row_count->convert_to<double>() - 1.0);
    return rel_diff <= options_value().ndv_max_error * 2;
}
AttributePtr StarSchemaDetection::find_leaf_node_col(const AttributePtr &column, const LogicalPlan::Ptr &plan) const {
    if (!base_leaf(plan)) return {};
    if (dynamic_cast<const LeafNode *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return plan->output_set().contains(*column) ? column : AttributePtr{};
    if (const auto *project = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        const auto output = project->output_set();
        for (const auto &col : output.iterator()) {
            if (col->semantic_equals(*column)) return find_leaf_node_col(col, project->child());
        }
        return {};
    }
    if (const auto *filter = dynamic_cast<const Filter *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return find_leaf_node_col(column, filter->child());
    return {};
}
bool StarSchemaDetection::has_statistics(const AttributePtr &column, const LogicalPlan::Ptr &plan) const {
    const auto leaf = base_leaf(plan);
    if (!leaf) return false;
    const auto col = find_leaf_node_col(column, plan);
    if (!col || !leaf->output_set().contains(*col)) return false;
    return leaf->stats(options_value().statistics).attribute_stats.contains(*col);
}
Expression::Children StarSchemaDetection::find_join_conditions(const LogicalPlan::Ptr &left,
    const LogicalPlan::Ptr &right, const Expression::Children &conditions) {
    const auto refs = left->output_set().united(right->output_set());
    Expression::Children comparisons, not_left, not_right, result;
    // Scala Seq.filter is eager: finish each pass before the next one. This
    // preserves reference inspection and exception order across predicates.
    for (const auto &condition : conditions)
        if (dynamic_cast<const BinaryComparison *>([&] { const auto planning_checked_borrow = condition; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) comparisons.push_back(condition);
    for (const auto &condition : comparisons)
        if (!can_evaluate(condition, *left)) not_left.push_back(condition);
    for (const auto &condition : not_left)
        if (!can_evaluate(condition, *right)) not_right.push_back(condition);
    for (const auto &condition : not_right)
        if (condition->references().subset_of(refs)) result.push_back(condition);
    return result;
}
bool StarSchemaDetection::is_selective_star_join(const Plans &dimensions, const Expression::Children &conditions) const {
    auto access = CurrentAccess::get();
    const auto physical = NodeFactory<PhysicalOperation>::make(access, options_value().collapse_project);
    for (const auto &plan : dimensions) {
        const auto operation = physical->unapply(plan);
        if (!operation || !dynamic_cast<const LeafNode *>(operation->[&] { const auto planning_checked_borrow = child; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) continue;
        bool local_predicates = false;
        for (const auto &condition : conditions) {
            if (!dynamic_cast<const IsNotNull *>([&] { const auto planning_checked_borrow = condition; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && can_evaluate(condition, *plan)) {
                local_predicates = true;
                break;
            }
        }
        const bool pushed_down_predicates = !operation->filters.empty() &&
            !std::all_of(operation->filters.begin(), operation->filters.end(),
                [](const auto &predicate) { return dynamic_cast<const IsNotNull *>([&] { const auto planning_checked_borrow = predicate; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); });
        if (local_predicates || pushed_down_predicates) return true;
    }
    return false;
}
std::optional<BigInt> StarSchemaDetection::get_table_access_cardinality(const LogicalPlan::Ptr &input) const {
    const auto leaf = base_leaf(input);
    if (!leaf || !leaf->stats(options_value().statistics).row_count) return {};
    if (options_value().statistics.cbo_enabled && input->stats(options_value().statistics).row_count)
        return input->stats(options_value().statistics).row_count;
    return leaf->stats(options_value().statistics).row_count;
}
std::vector<StarSchemaDetection::Input> StarSchemaDetection::reorder_star_joins(
    const std::vector<Input> &input, const Expression::Children &conditions) const {
    if (input.size() < 2) throw std::logic_error("reorderStarJoins requires at least two inputs");
    Plans eligible;
    for (const auto &item : input) if (dynamic_cast<const Inner *>([&] { const auto planning_checked_borrow = item.second; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) eligible.push_back(item.first);
    auto star = find_star_joins(eligible, conditions);
    if (star.empty()) return {};
    Plans dimensions(star.begin() + 1, star.end());
    if (!is_selective_star_join(dimensions, conditions)) return {};
    std::vector<TableAccessCardinality> sorted;
    for (const auto &plan : dimensions) sorted.push_back({plan, get_table_access_cardinality(plan)});
    std::stable_sort(sorted.begin(), sorted.end(), [](const auto &a, const auto &b) { return a.size < b.size; });
    std::vector<Input> result{{star.front(), [&] { auto access = CurrentAccess::get(); return NodeFactory<Inner>::make(access); }()}};
    for (const auto &dim : sorted) result.emplace_back(dim.plan, [&] { auto access = CurrentAccess::get(); return NodeFactory<Inner>::make(access); }());
    return result;
}
} // namespace cspark::catalyst
