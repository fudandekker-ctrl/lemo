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
#include "cspark/catalyst/analysis/pull_out_nondeterministic.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
PullOutNondeterministic::Mapping PullOutNondeterministic::get_nondeter_to_attr(const LogicalPlan::Expressions &expressions) {
    Mapping result;
    for (const auto &root : expressions) if (!root->deterministic()) {
        std::unordered_set<Expression::Ptr, ExpressionHash, StructuralExpressionEquals> seen;
        root->foreach([&](const Expression::Ptr &e) {
            if (!dynamic_cast<const Nondeterministic *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) &&
                !(dynamic_cast<const UserDefinedExpression *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !e->deterministic())) return;
            // Source distinct is per root; the final toMap keeps the last
            // named value for a structural key across different roots.
            if (!seen.insert(e).second) return;
            auto named = CurrentAccess::get().cast<const NamedExpression>(e);
            if (!named) named = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, e, "_nondeterministic"); }();
            result.insert_or_assign(e, std::move(named));
        });
    }
    return result;
}
LogicalPlan::Ptr PullOutNondeterministic::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null nondeterministic extraction plan");
    return plan->resolve_operators_up([&](const Ptr &p) { return apply_locally(p); });
}
std::optional<LogicalPlan::Ptr> PullOutNondeterministic::apply_locally(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null local nondeterministic extraction plan");
    if (!plan->resolved() || CurrentAccess::get().cast<const Project>(plan) || CurrentAccess::get().cast<const Filter>(plan)) return plan;
    const auto project_child = [](const Ptr &child, const Mapping &mapping) -> Ptr {
        const auto output = child->output();
        Project::ProjectList expressions(output.begin(), output.end());
        for (const auto &entry : mapping) expressions.push_back(entry.second);
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(expressions), child); }();
    };
    const auto substitute = [](const Ptr &p, const Mapping &mapping) {
        return p->transform_expressions([&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
            const auto found = mapping.find(e);
            if (found != mapping.end()) return found->second->to_attribute();
            return {};
        });
    };
    if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(plan); aggregate &&
        [&] { const auto planning_range_0 = aggregate->grouping_expressions(); return std::any_of(planning_range_0.begin(), planning_range_0.end(), [](const auto &e) { return !e->deterministic(); }); }()) {
        const auto mapping = get_nondeter_to_attr(aggregate->grouping_expressions());
        auto child = project_child(aggregate->child(), mapping);
        return substitute(plan, mapping)->with_new_children({std::move(child)});
    }
    if (CurrentAccess::get().cast<const CollectMetrics>(plan)) return plan;
    if (const auto generate = CurrentAccess::get().cast<const Generate>(plan); generate &&
        CurrentAccess::get().cast<const UserDefinedGenerator>(generate->generator())) return plan;
    const auto unary = CurrentAccess::get().cast<const UnaryNode>(plan);
    if (!unary) return {};
    const auto output = plan->output(), child_output = unary->child()->output();
    if (output.size() != child_output.size() || !std::equal(output.begin(), output.end(), child_output.begin(),
        [](const auto &a, const auto &b) { return a->fast_equals(*b); })) return {};
    if ([&] { const auto planning_range_0 = plan->expressions(); return std::none_of(planning_range_0.begin(), planning_range_0.end(), [](const auto &e) { return !e->deterministic(); }); }()) return {};
    const auto mapping = get_nondeter_to_attr(plan->expressions().to_vector());
    auto transformed = substitute(plan, mapping);
    auto child = project_child(unary->child(), mapping);
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(output.begin(), output.end()), transformed->with_new_children({std::move(child)})); }();
}
} // namespace cspark::catalyst
