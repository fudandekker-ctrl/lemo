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
size_t EquivalentExpressionMemberHash::operator()(const cppgc::Member<const Expression> &key) const {
    auto access = execution::CurrentAccess::get();
    auto expression = access.local(key);
    return (31U + expression->semantic_hash()) * 31U + expression->height();
}
bool EquivalentExpressionMemberEqual::operator()(const cppgc::Member<const Expression> &a,
                                                 const cppgc::Member<const Expression> &b) const {
    auto access = execution::CurrentAccess::get();
    auto left = access.local(a), right = access.local(b);
    return left->height() == right->height() && left->semantic_equals(*right);
}
int32_t ExpressionStats::add_count(int32_t count) const {
    uint32_t bits = static_cast<uint32_t>(fields_.get<1>()) + static_cast<uint32_t>(count);
    std::memcpy(&fields_.get<1>(), &bits, sizeof(bits));
    return fields_.get<1>();
}
bool EquivalentExpressions::supported_expression(const Expression::Ptr &expr) const {
    return !expr->tree_pattern_bits().contains_pattern(TreePattern::LAMBDA_VARIABLE) &&
        !(expr->tree_pattern_bits().contains_pattern(TreePattern::PLAN_EXPRESSION) &&
          in_running_task() && in_running_task()());
}
bool EquivalentExpressions::update_expr_in_map(const Expression::Ptr &expr, Map &map, int32_t use_count) const {
    if (!expr->deterministic()) return false;
    auto access = execution::CurrentAccess::get();
    const auto key = access.member(expr);
    const auto found = map.find(key);
    if (found == map.end()) {
        if (use_count > 0) map.emplace(key, access.member(NodeFactory<ExpressionStats>::make(access, expr, use_count)));
        return false;
    }
    // Scala Int addition wraps; retain the same managed Stats instance.
    const auto stats = access.local(found->second);
    const auto count = stats->add_count(use_count);
    if (count > 0) return true;
    if (count < 0) throw std::logic_error("Cannot update expression with negative use count");
    map.erase(found);
    return false;
}
bool EquivalentExpressions::add_expr(const Expression::Ptr &expr) const {
    return supported_expression(expr) && update_expr_in_map(expr, fields_.get<3>());
}
Expression::Ptr EquivalentExpressions::skip_for_shortcut(const Expression::Ptr &expr) const {
    if (skip_shortcut()) {
        if (const auto *node = dynamic_cast<const And *>(expr.operator->())) return node->left();
        if (const auto *node = dynamic_cast<const Or *>(expr.operator->())) return node->left();
    }
    return expr;
}
void EquivalentExpressions::update_expr_tree(const Expression::Ptr &expr, Map &map, int32_t use_count) const {
    if (use_count == 0 || dynamic_cast<const LeafExpressionMarker *>(expr.operator->())) return;
    if (update_expr_in_map(expr, map, use_count)) return;
    if (is_codegen_fallback() && is_codegen_fallback()(expr)) return;
    const auto direction = use_count > 0 ? 1 : -1;
    if (const auto *conditional = dynamic_cast<const ConditionalExpression *>(expr.operator->())) {
        for (const auto &child : conditional->always_evaluated_inputs())
            update_expr_tree(skip_for_shortcut(child), map, direction);
        for (const auto &group : conditional->branch_groups())
            if (!group.empty()) update_common_exprs(group, map, direction);
    } else {
        for (const auto &child : skip_for_shortcut(expr)->children()) update_expr_tree(child, map, direction);
    }
}
void EquivalentExpressions::update_common_exprs(const Expression::Children &exprs, Map &map, int32_t use_count) const {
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
            return execution::CurrentAccess::get().local(a.first)->height() < execution::CurrentAccess::get().local(b.first)->height();
        });
        const auto stats = execution::CurrentAccess::get().local(highest->second);
        update_expr_tree(stats->expression(), local, -stats->use_count());
        update_expr_tree(stats->expression(), map, use_count);
    }
}
void EquivalentExpressions::add_expr_tree(const Expression::Ptr &expr) const {
    if (supported_expression(expr)) update_expr_tree(expr, fields_.get<3>());
}
PlanningBorrow<const ExpressionStats> EquivalentExpressions::get_expr_state(const Expression::Ptr &expr) const {
    auto access = execution::CurrentAccess::get();
    if (!supported_expression(expr)) return {};
    const auto found = fields_.get<3>().find(access.member(expr));
    return found == fields_.get<3>().end() ? PlanningBorrow<const ExpressionStats>{} : access.local(found->second);
}
std::vector<PlanningBorrow<const ExpressionStats>> EquivalentExpressions::get_all_expr_states(int32_t count) const {
    std::vector<PlanningBorrow<const ExpressionStats>> result;
    for (const auto &entry : fields_.get<3>()) { auto stats = execution::CurrentAccess::get().local(entry.second); if (stats->use_count() > count) result.push_back(std::move(stats)); }
    std::sort(result.begin(), result.end(), [](const auto &a, const auto &b) { return a->expression()->height() < b->expression()->height(); });
    return result;
}
Expression::Children EquivalentExpressions::get_common_subexpressions() const {
    Expression::Children result;
    for (const auto &stats : get_all_expr_states(1)) result.push_back(stats->expression());
    return result;
}
std::string EquivalentExpressions::debug_string(bool all) const {
    std::ostringstream out;
    out << "Equivalent expressions:\n";
    for (const auto &entry : fields_.get<3>()) {
        const auto stats = execution::CurrentAccess::get().local(entry.second);
        if (all || stats->use_count() > 1) out << "  " << stats->expression()->simple_string() << ": useCount = " << stats->use_count() << '\n';
    }
    return out.str();
}
} // namespace cspark::catalyst
