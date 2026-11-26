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
#include "lemo/catalyst/optimizer/foldable_propagation.hpp"
#include "lemo/catalyst/analysis/cleanup_aliases.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
namespace lemo::catalyst {
namespace {
bool can_propagate_foldables(const LogicalPlan::Ptr &plan) {
    return CurrentAccess::get().cast<const Filter>(plan) || CurrentAccess::get().cast<const SubqueryAlias>(plan) ||
        CurrentAccess::get().cast<const Window>(plan) || CurrentAccess::get().cast<const Sample>(plan) ||
        CurrentAccess::get().cast<const GlobalLimit>(plan) || CurrentAccess::get().cast<const LocalLimit>(plan) ||
        CurrentAccess::get().cast<const Offset>(plan) || CurrentAccess::get().cast<const Generate>(plan) ||
        CurrentAccess::get().cast<const Distinct>(plan) || CurrentAccess::get().cast<const AppendColumns>(plan) ||
        CurrentAccess::get().cast<const AppendColumnsWithObject>(plan) || CurrentAccess::get().cast<const TypedFilter>(plan) ||
        CurrentAccess::get().cast<const RepartitionByExpression>(plan) || CurrentAccess::get().cast<const Repartition>(plan) ||
        CurrentAccess::get().cast<const RebalancePartitions>(plan) || CurrentAccess::get().cast<const Sort>(plan);
}
}
FoldablePropagation::Foldables FoldablePropagation::collect_foldables(const LogicalPlan::Expressions &expressions) {
    Foldables::Entries entries;
    for (const auto &expression : expressions)
        if (auto alias = CurrentAccess::get().cast<const Alias>(expression))
            // Propagation duplicates the value into consumers, where later
            // pruning/inlining can remove the original eager evaluation.
            if (alias->child()->foldable() && alias->child()->deterministic() &&
                    !alias->child()->throwable()) entries.emplace_back(alias->to_attribute(), alias);
    return Foldables(std::move(entries));
}
LogicalPlan::Ptr FoldablePropagation::replace_foldable(const Ptr &plan, const Foldables &foldables) {
    if (!foldables.size()) return plan;
    return plan->transform_expressions([&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (const auto attribute = CurrentAccess::get().cast<const AttributeReference>(expression))
            if (const auto alias = foldables.get(*attribute)) return (*alias)->with_name(attribute->name());
        return {};
    });
}
std::pair<LogicalPlan::Ptr, FoldablePropagation::Foldables> FoldablePropagation::propagate_foldables(const Ptr &plan) {
    if (CurrentAccess::get().cast<const Project>(plan) || (CurrentAccess::get().cast<const Aggregate>(plan) && !plan->is_streaming())) {
        auto child = propagate_foldables(plan->children()[0]);
        auto rewritten = replace_foldable(plan->with_new_children({child.first}), child.second);
        if (const auto project = CurrentAccess::get().cast<const Project>(rewritten))
            return {rewritten, collect_foldables(LogicalPlan::Expressions(project->project_list().begin(), project->project_list().end()))};
        const auto aggregate = CurrentAccess::get().cast<const Aggregate>(rewritten);
        return {rewritten, collect_foldables([&] { const auto values = aggregate->aggregate_expressions(); return LogicalPlan::Expressions(values.begin(), values.end()); }())};
    }
    if (const auto expand = CurrentAccess::get().cast<const Expand>(plan)) {
        auto child = propagate_foldables(expand->child());
        auto rewritten = CurrentAccess::get().cast<const Expand>(plan->with_new_children({child.first}));
        if (!child.second.size()) return {rewritten, child.second};
        auto projections = rewritten->projections();
        bool changed = false;
        for (auto &row : projections) for (auto &expression : row) {
            auto replacement = expression->transform([&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
                if (const auto attribute = CurrentAccess::get().cast<const AttributeReference>(node))
                    if (const auto alias = child.second.get(*attribute)) return *alias;
                return {};
            });
            changed |= !expression->fast_equals(*replacement);
            expression = std::move(replacement);
        }
        if (changed) {
            auto result = CurrentOrigin::with_origin(rewritten->origin(), [&] { return [&] { auto access = CurrentAccess::get(); return NodeFactory<Expand>::make(access, projections, rewritten->output(), rewritten->child()); }(); });
            result->copy_tags_from(*rewritten);
            return {result, child.second};
        }
        return {rewritten, child.second};
    }
    if (CurrentAccess::get().cast<const UnaryNode>(plan) && can_propagate_foldables(plan)) {
        auto child = propagate_foldables(plan->children()[0]);
        return {replace_foldable(plan->with_new_children({child.first}), child.second), child.second};
    }
    if (const auto join = CurrentAccess::get().cast<const Join>(plan)) if (!join->left()->is_streaming() || !join->right()->is_streaming()) {
        auto left = propagate_foldables(join->left()), right = propagate_foldables(join->right());
        auto foldables = left.second.concat(right.second);
        auto rewritten = CurrentAccess::get().cast<const Join>(replace_foldable(plan->with_new_children({left.first, right.first}), foldables));
        AttributeSet missing;
        const auto &type = rewritten->join_type();
        if (CurrentAccess::get().cast<const LeftOuter>(type) || CurrentAccess::get().cast<const LeftSingle>(type)) missing = rewritten->right()->output_set();
        else if (CurrentAccess::get().cast<const RightOuter>(type)) missing = rewritten->left()->output_set();
        else if (CurrentAccess::get().cast<const FullOuter>(type)) missing = rewritten->left()->output_set().united(rewritten->right()->output_set());
        Foldables::Entries entries;
        for (const auto &entry : foldables.iterator()) if (!missing.contains(*entry.first)) entries.push_back(entry);
        return {rewritten, Foldables(std::move(entries))};
    }
    return {plan->map_children([](const Ptr &child) { return propagate_foldables(child).first; }), Foldables{}};
}
LogicalPlan::Ptr FoldablePropagation::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null FoldablePropagation plan");
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<CleanupAliases>::make(access); }()->apply(propagate_foldables(plan).first);
}
} // namespace lemo::catalyst
