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
#include "cspark/catalyst/optimizer/optimize_in.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"

namespace cspark::catalyst {
std::optional<Expression::Ptr> OptimizeIn::optimize(const Expression::Ptr &expression) const {
    const auto node = CurrentAccess::get().cast<const In>(expression);
    if (!node) return {};
    const auto &value = node->value();
    const auto &list = node->list();
    // Keep the exact source case order. Current empty-list behavior does not
    // evaluate value, even if its native computation is volatile or throws.
    if (list.empty()) {
        if (!node->legacy_null_in_empty_behavior()) return Literal::false_literal();
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<If>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<IsNotNull>::make(access, value); }(), Literal::false_literal(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(duckdb::LogicalType::BOOLEAN)); }()); }();
    }
    if (!node->in_set_convertible()) return {};
    const ExpressionSet distinct(list.to_vector());
    const auto &new_list = distinct.iterator();
    if (new_list.size() == 1 && !dynamic_cast<const CreateNamedStruct *>([&] { const auto planning_checked_borrow = value; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) &&
        !CurrentAccess::get().cast<const CreateNamedStruct>(new_list.front())) {
        if (!bindings_value().equality) throw std::logic_error("OptimizeIn requires native equality binding");
        auto bound = bindings_value().equality(value, new_list.front());
        if (!bound || bound->left() != value || bound->right() != new_list.front() || !bound->binding_matches_input())
            throw std::logic_error("OptimizeIn received invalid native equality binding");
        return bound;
    }
    // SQLConf's Int setting has no nonnegative constraint. Avoid unsigned
    // conversion of negative thresholds, while retaining the strict > test.
    if (conversion_threshold_value() < 0 || new_list.size() > static_cast<size_t>(conversion_threshold_value())) {
        std::vector<duckdb::Value> values;
        values.reserve(new_list.size());
        for (const auto &item : new_list) {
            // Source Literal.eval(EmptyRow) only exposes its stored value.
            // Never evaluate an arbitrary foldable expression in this rule.
            values.push_back(static_cast<const Literal &>(*item).value());
        }
        auto candidate = [&] { auto access = CurrentAccess::get(); return NodeFactory<InSet>::make(access, value, LiteralValueSet(std::move(values)), node->legacy_null_in_empty_behavior()); }();
        if (!bindings_value().in_set) throw std::logic_error("OptimizeIn requires native InSet binding");
        auto bound = bindings_value().in_set(candidate);
        if (!bound || bound->child() != value || bound->hset_ptr() != candidate->hset_ptr() ||
            bound->legacy_null_in_empty_behavior() != node->legacy_null_in_empty_behavior() || !bound->binding_matches_input())
            throw std::logic_error("OptimizeIn received invalid native InSet binding");
        return bound;
    }
    if (new_list.size() < list.size()) {
        auto candidate = [&] { auto access = CurrentAccess::get(); return NodeFactory<In>::make(access, value, new_list, node->legacy_null_in_empty_behavior()); }();
        if (!bindings_value().in) throw std::logic_error("OptimizeIn requires native In binding");
        auto bound = bindings_value().in(candidate);
        if (!bound || bound->value() != value || bound->list().to_vector() != new_list ||
            bound->legacy_null_in_empty_behavior() != node->legacy_null_in_empty_behavior() || !bound->binding_matches_input())
            throw std::logic_error("OptimizeIn received invalid native In binding");
        return bound;
    }
    return {};
}
LogicalPlan::Ptr OptimizeIn::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null OptimizeIn plan");
    const auto contains_in = [](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::IN); };
    return plan->transform_with_pruning(contains_in, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        return node->transform_expressions_down_with_pruning(contains_in, rule_id(), [&](const Expression::Ptr &expression) {
            return optimize(expression);
        });
    });
}
} // namespace cspark::catalyst
