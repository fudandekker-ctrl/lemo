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
#include "lemo/catalyst/optimizer/eliminate_limits.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"

namespace lemo::catalyst {
int32_t EliminateLimits::evaluate_integer(const Expression::Ptr &expression) const {
    if (!options_value().evaluate) throw UnsupportedOptimizerPath("EliminateLimits requires native constant evaluation");
    const auto result = options_value().evaluate(expression);
    if (result.error()) std::rethrow_exception(result.error());
    const auto *value = result.value();
    if (!value) throw UnsupportedOptimizerPath("EliminateLimits requires native foldable evaluation qualification");
    if (value->type() != duckdb::LogicalType::INTEGER || value->IsNull())
        throw UnsupportedOptimizerPath("EliminateLimits requires a non-NULL native INTEGER count");
    return value->GetValue<int32_t>();
}
bool EliminateLimits::can_eliminate(const Expression::Ptr &limit, const Ptr &child) const {
    if (!limit->foldable()) return false;
    const auto bound = child->max_rows();
    return bound && *bound <= evaluate_integer(limit);
}
Expression::Ptr EliminateLimits::combined_count(const Expression::Ptr &inner, const Expression::Ptr &outer) const {
    if (!options_value().bind_least) throw UnsupportedOptimizerPath("EliminateLimits requires native Least binding");
    const auto description = [&] { auto access = CurrentAccess::get(); return NodeFactory<Least>::make(access, Expression::Children{inner, outer}); }();
    const auto bound = options_value().bind_least(description);
    if (!bound || !bound->binding_matches_input() || bound->children().size() != 2 ||
        bound->children()[0] != inner || bound->children()[1] != outer || bound->data_type() != duckdb::LogicalType::INTEGER)
        throw UnsupportedOptimizerPath("EliminateLimits requires original INTEGER Least operands and valid native binding");
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(evaluate_integer(bound))); }();
}
LogicalPlan::Ptr EliminateLimits::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("EliminateLimits: null plan");
    return plan->transform_down_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::LIMIT);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto global = CurrentAccess::get().cast<const GlobalLimit>(node);
        const auto local = CurrentAccess::get().cast<const LocalLimit>(node);
        const auto pair = global ? Limit::unapply(*global) : std::nullopt;
        // Spark's evaluations and Least result contract are int4. Preserve the
        // native wider LP instead of narrowing its counts in an optional rule.
        const auto count = global ? global->limit_expr() : local ? local->limit_expr() : Expression::Ptr{};
        if (count && count->data_type() == duckdb::LogicalType::BIGINT) return {};
        // The complete G-L pair must be considered before a standalone Global.
        if (pair && can_eliminate(pair->first, pair->second)) return pair->second;
        if (global && can_eliminate(global->limit_expr(), global->child())) return global->child();
        if (!count) return {};
        if (const auto zero = IntegerLiteral::unapply(*count); zero && *zero == 0) {
            const auto child = global ? global->child() : local->child();
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<LocalRelation>::make(access, child->output(), nullptr, child->is_streaming()); }();
        }
        const auto copy_count = [](const Ptr &original, const Ptr &child, const Expression::Ptr &expression) {
            return original->with_new_children({child})->map_expressions([&](const Expression::Ptr &) { return expression; });
        };
        if (global) {
            if (const auto inner = CurrentAccess::get().cast<const GlobalLimit>(global->child());
                inner && inner->limit_expr()->data_type() != duckdb::LogicalType::BIGINT)
                return copy_count(node, inner->child(), combined_count(inner->limit_expr(), count));
        }
        if (local) {
            if (const auto inner = CurrentAccess::get().cast<const LocalLimit>(local->child());
                inner && inner->limit_expr()->data_type() != duckdb::LogicalType::BIGINT)
                return copy_count(node, inner->child(), combined_count(inner->limit_expr(), count));
        }
        if (pair) {
            if (const auto inner = CurrentAccess::get().cast<const GlobalLimit>(pair->second)) {
                if (const auto inner_pair = Limit::unapply(*inner);
                        inner_pair && inner_pair->first->data_type() != duckdb::LogicalType::BIGINT) {
                    const auto expression = combined_count(inner_pair->first, count);
                    const auto new_local = copy_count(global->child(), inner_pair->second, expression);
                    return copy_count(node, new_local, expression);
                }
            }
        }
        return {};
    });
}
} // namespace lemo::catalyst
