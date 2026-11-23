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
#include "cspark/catalyst/expressions/equivalent_expressions.hpp"
#include "cspark/catalyst/expressions/conditional_expression.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include <cstring>
#include <sstream>

namespace cspark::catalyst {
bool EquivalentExpressions::supported_expression(const Expression::Ptr &expr) const {
    return !expr->tree_pattern_bits().contains_pattern(TreePattern::LAMBDA_VARIABLE) &&
        !(expr->tree_pattern_bits().contains_pattern(TreePattern::PLAN_EXPRESSION) &&
          options_.in_running_task && options_.in_running_task());
}
bool EquivalentExpressions::update_expr_in_map(const Expression::Ptr &expr, Map &map, int32_t use_count) {
    if (!expr->deterministic()) return false;
    const ExpressionEquals key(expr);
    const auto found = map.find(key);
    if (found == map.end()) {
        if (use_count > 0) map.emplace(key, std::make_shared<ExpressionStats>(ExpressionStats{expr, use_count}));
        return false;
    }
    // Scala Int addition wraps; do not introduce signed-overflow UB in C++.
    uint32_t bits = static_cast<uint32_t>(found->second->use_count) + static_cast<uint32_t>(use_count);
    std::memcpy(&found->second->use_count, &bits, sizeof(bits));
    if (found->second->use_count > 0) return true;
    if (found->second->use_count < 0) throw std::logic_error("Cannot update expression with negative use count");
    map.erase(found);
    return false;
}
bool EquivalentExpressions::add_expr(const Expression::Ptr &expr) {
    return supported_expression(expr) && update_expr_in_map(expr, equivalence_map_);
}
Expression::Ptr EquivalentExpressions::skip_for_shortcut(const Expression::Ptr &expr) const {
    if (options_.skip_for_shortcut) {
        if (const auto *node = dynamic_cast<const And *>(expr.get())) return node->left();
        if (const auto *node = dynamic_cast<const Or *>(expr.get())) return node->left();
    }
    return expr;
}
void EquivalentExpressions::update_expr_tree(const Expression::Ptr &expr, Map &map, int32_t use_count) {
    if (use_count == 0 || dynamic_cast<const LeafExpressionMarker *>(expr.get())) return;
    if (update_expr_in_map(expr, map, use_count)) return;
    if (options_.is_codegen_fallback && options_.is_codegen_fallback(expr)) return;
    const auto direction = use_count > 0 ? 1 : -1;
    if (const auto *conditional = dynamic_cast<const ConditionalExpression *>(expr.get())) {
        for (const auto &child : conditional->always_evaluated_inputs())
            update_expr_tree(skip_for_shortcut(child), map, direction);
        for (const auto &group : conditional->branch_groups())
            if (!group.empty()) update_common_exprs(group, map, direction);
    } else {
        for (const auto &child : skip_for_shortcut(expr)->children()) update_expr_tree(child, map, direction);
    }
}
void EquivalentExpressions::update_common_exprs(const Expression::Children &exprs, Map &map, int32_t use_count) {
    if (exprs.size() <= 1) throw std::logic_error("Common expression group must have more than one branch");
    Map local;
    update_expr_tree(exprs.front(), local);
    for (size_t index = 1; index < exprs.size(); ++index) {
        Map other;
        update_expr_tree(exprs[index], other);
        for (auto it = local.begin(); it != local.end();) {
            if (other.find(it->first) == other.end()) it = local.erase(it);
            else ++it;
        }
    }
    while (!local.empty()) {
        const auto highest = std::max_element(local.begin(), local.end(), [](const auto &a, const auto &b) {
            return a.first.height() < b.first.height();
        });
        const auto stats = highest->second;
        update_expr_tree(stats->expr, local, -stats->use_count);
        update_expr_tree(stats->expr, map, use_count);
    }
}
void EquivalentExpressions::add_expr_tree(const Expression::Ptr &expr) {
    if (supported_expression(expr)) update_expr_tree(expr, equivalence_map_);
}
std::shared_ptr<const ExpressionStats> EquivalentExpressions::get_expr_state(const Expression::Ptr &expr) const {
    if (!supported_expression(expr)) return {};
    const auto found = equivalence_map_.find(ExpressionEquals(expr));
    return found == equivalence_map_.end() ? nullptr : found->second;
}
std::vector<std::shared_ptr<const ExpressionStats>> EquivalentExpressions::get_all_expr_states(int32_t count) const {
    std::vector<std::shared_ptr<const ExpressionStats>> result;
    for (const auto &entry : equivalence_map_) if (entry.second->use_count > count) result.push_back(entry.second);
    std::sort(result.begin(), result.end(), [](const auto &a, const auto &b) { return a->expr->height() < b->expr->height(); });
    return result;
}
Expression::Children EquivalentExpressions::get_common_subexpressions() const {
    Expression::Children result;
    for (const auto &stats : get_all_expr_states(1)) result.push_back(stats->expr);
    return result;
}
std::string EquivalentExpressions::debug_string(bool all) const {
    std::ostringstream out;
    out << "Equivalent expressions:\n";
    for (const auto &entry : equivalence_map_) {
        const auto &stats = entry.second;
        if (all || stats->use_count > 1) out << "  " << stats->expr->simple_string() << ": useCount = " << stats->use_count << '\n';
    }
    return out.str();
}
} // namespace cspark::catalyst
