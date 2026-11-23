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
            if (!dynamic_cast<const Nondeterministic *>(e.get()) &&
                !(dynamic_cast<const UserDefinedExpression *>(e.get()) && !e->deterministic())) return;
            // Source distinct is per root; the final toMap keeps the last
            // named value for a structural key across different roots.
            if (!seen.insert(e).second) return;
            auto named = std::dynamic_pointer_cast<const NamedExpression>(e);
            if (!named) named = std::make_shared<Alias>(e, "_nondeterministic");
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
    if (!plan->resolved() || dynamic_cast<const Project *>(plan.get()) || dynamic_cast<const Filter *>(plan.get())) return plan;
    const auto project_child = [](const Ptr &child, const Mapping &mapping) -> Ptr {
        const auto output = child->output();
        Project::ProjectList expressions(output.begin(), output.end());
        for (const auto &entry : mapping) expressions.push_back(entry.second);
        return std::make_shared<Project>(std::move(expressions), child);
    };
    const auto substitute = [](const Ptr &p, const Mapping &mapping) {
        return p->transform_expressions([&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
            const auto found = mapping.find(e);
            if (found != mapping.end()) return found->second->to_attribute();
            return {};
        });
    };
    if (const auto *aggregate = dynamic_cast<const Aggregate *>(plan.get()); aggregate &&
        std::any_of(aggregate->grouping_expressions().begin(), aggregate->grouping_expressions().end(), [](const auto &e) { return !e->deterministic(); })) {
        const auto mapping = get_nondeter_to_attr(aggregate->grouping_expressions());
        auto child = project_child(aggregate->child(), mapping);
        return substitute(plan, mapping)->with_new_children({std::move(child)});
    }
    if (dynamic_cast<const CollectMetrics *>(plan.get())) return plan;
    if (const auto *generate = dynamic_cast<const Generate *>(plan.get()); generate &&
        dynamic_cast<const UserDefinedGenerator *>(generate->generator().get())) return plan;
    const auto *unary = dynamic_cast<const UnaryNode *>(plan.get());
    if (!unary) return {};
    const auto output = plan->output(), child_output = unary->child()->output();
    if (output.size() != child_output.size() || !std::equal(output.begin(), output.end(), child_output.begin(),
        [](const auto &a, const auto &b) { return a->fast_equals(*b); })) return {};
    if (std::none_of(plan->expressions().begin(), plan->expressions().end(), [](const auto &e) { return !e->deterministic(); })) return {};
    const auto mapping = get_nondeter_to_attr(plan->expressions());
    auto transformed = substitute(plan, mapping);
    auto child = project_child(unary->child(), mapping);
    return std::make_shared<Project>(Project::ProjectList(output.begin(), output.end()), transformed->with_new_children({std::move(child)}));
}
} // namespace cspark::catalyst
