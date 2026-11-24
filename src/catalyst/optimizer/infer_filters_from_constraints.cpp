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
#include "cspark/catalyst/optimizer/infer_filters_from_constraints.hpp"
namespace cspark::catalyst {
namespace {
template<class T> bool is(const JoinType::Ptr &type) { return dynamic_cast<const T *>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) != nullptr; }
}
Expression::Ptr InferFiltersFromConstraints::conjunction(const ExpressionSet &set) const {
    const auto &predicates = set.iterator();
    auto result = predicates.at(0);
    for (size_t i = 1; i < predicates.size(); ++i) result = [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, result, predicates[i], options_value().conjunction); }();
    return result;
}
LogicalPlan::Ptr InferFiltersFromConstraints::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null InferFiltersFromConstraints plan");
    if (!options_value().constraints.constraint_propagation_enabled) return plan;
    // The source does not pass ruleId to this traversal.
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::FILTER) || bits.contains_pattern(TreePattern::JOIN);
    }, unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto *filter = dynamic_cast<const Filter *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            const auto constraints = filter->constraints(options_value().constraints);
            auto existing = filter->child()->constraints(options_value().constraints).concat(split_conjunctive_predicates(filter->condition()));
            auto added = constraints.difference(existing.iterator());
            if (added.empty()) return node;
            auto projection = filter->projection_options(); projection.empty_to_null_ordering_compatible = false;
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, conjunction(added), filter->condition(), options_value().conjunction); }(), filter->child(), projection); }();
        }
        if (const auto *join = dynamic_cast<const Join *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            const auto &type = join->join_type();
            if (is<InnerLike>(type) || is<LeftSemi>(type)) {
                const auto constraints = get_all_constraints(join->left(), join->right(), join->condition());
                const auto left = infer_new_filter(join->left(), constraints);
                const auto right = infer_new_filter(join->right(), constraints);
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, left, right, type, join->condition(), join->hint()); }();
            }
            if (is<RightOuter>(type)) {
                const auto constraints = get_all_constraints(join->left(), join->right(), join->condition());
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, infer_new_filter(join->left(), constraints), join->right(), type, join->condition(), join->hint()); }();
            }
            if (is<LeftOuter>(type) || is<LeftAnti>(type)) {
                const auto constraints = get_all_constraints(join->left(), join->right(), join->condition());
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, join->left(), infer_new_filter(join->right(), constraints), type, join->condition(), join->hint()); }();
            }
            return node;
        }
        return {};
    });
}
ExpressionSet InferFiltersFromConstraints::get_all_constraints(const Ptr &left, const Ptr &right, const std::optional<Expression::Ptr> &condition) const {
    auto base = left->constraints(options_value().constraints).concat(right->constraints(options_value().constraints).iterator());
    if (condition) base = base.concat(ExpressionSet(split_conjunctive_predicates(*condition)).iterator());
    return base.concat(infer_additional_constraints(base).iterator());
}
LogicalPlan::Ptr InferFiltersFromConstraints::infer_new_filter(const Ptr &plan, const ExpressionSet &constraints) const {
    auto added = constraints.concat(construct_is_not_null_constraints(constraints, plan->output()).iterator()).filter([&](const Expression::Ptr &condition) {
        const auto references = condition->references();
        return !references.empty() && references.subset_of(plan->output_set()) && condition->deterministic();
    }).difference(plan->constraints(options_value().constraints).iterator());
    if (added.empty()) return plan;
    auto projection = options_value().projection; projection.empty_to_null_ordering_compatible = false;
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, conjunction(added), plan, projection); }();
}
} // namespace cspark::catalyst
