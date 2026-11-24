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
#include "cspark/catalyst/optimizer/foldable_propagation.hpp"
#include "cspark/catalyst/analysis/cleanup_aliases.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/object.hpp"
namespace cspark::catalyst {
namespace {
bool can_propagate_foldables(const LogicalPlan::Ptr &plan) {
    return dynamic_cast<const Filter *>(plan.get()) || dynamic_cast<const SubqueryAlias *>(plan.get()) ||
        dynamic_cast<const Window *>(plan.get()) || dynamic_cast<const Sample *>(plan.get()) ||
        dynamic_cast<const GlobalLimit *>(plan.get()) || dynamic_cast<const LocalLimit *>(plan.get()) ||
        dynamic_cast<const Offset *>(plan.get()) || dynamic_cast<const Generate *>(plan.get()) ||
        dynamic_cast<const Distinct *>(plan.get()) || dynamic_cast<const AppendColumns *>(plan.get()) ||
        dynamic_cast<const RepartitionByExpression *>(plan.get()) || dynamic_cast<const Repartition *>(plan.get()) ||
        dynamic_cast<const RebalancePartitions *>(plan.get()) || dynamic_cast<const Sort *>(plan.get());
}
}
FoldablePropagation::Foldables FoldablePropagation::collect_foldables(const LogicalPlan::Expressions &expressions) {
    Foldables::Entries entries;
    for (const auto &expression : expressions)
        if (auto alias = std::dynamic_pointer_cast<const Alias>(expression))
            if (alias->child()->foldable()) entries.emplace_back(alias->to_attribute(), alias);
    return Foldables(std::move(entries));
}
LogicalPlan::Ptr FoldablePropagation::replace_foldable(const Ptr &plan, const Foldables &foldables) {
    if (!foldables.size()) return plan;
    return plan->transform_expressions([&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (const auto *attribute = dynamic_cast<const AttributeReference *>(expression.get()))
            if (const auto alias = foldables.get(*attribute)) return (*alias)->with_name(attribute->name());
        return {};
    });
}
std::pair<LogicalPlan::Ptr, FoldablePropagation::Foldables> FoldablePropagation::propagate_foldables(const Ptr &plan) {
    if (dynamic_cast<const Project *>(plan.get()) || (dynamic_cast<const Aggregate *>(plan.get()) && !plan->is_streaming())) {
        auto child = propagate_foldables(plan->children()[0]);
        auto rewritten = replace_foldable(plan->with_new_children({child.first}), child.second);
        if (const auto *project = dynamic_cast<const Project *>(rewritten.get()))
            return {rewritten, collect_foldables(LogicalPlan::Expressions(project->project_list().begin(), project->project_list().end()))};
        const auto *aggregate = dynamic_cast<const Aggregate *>(rewritten.get());
        return {rewritten, collect_foldables(LogicalPlan::Expressions(aggregate->aggregate_expressions().begin(), aggregate->aggregate_expressions().end()))};
    }
    if (const auto *expand = dynamic_cast<const Expand *>(plan.get())) {
        auto child = propagate_foldables(expand->child());
        auto rewritten = std::dynamic_pointer_cast<const Expand>(plan->with_new_children({child.first}));
        if (!child.second.size()) return {rewritten, child.second};
        auto projections = rewritten->projections();
        bool changed = false;
        for (auto &row : projections) for (auto &expression : row) {
            auto replacement = expression->transform([&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
                if (const auto *attribute = dynamic_cast<const AttributeReference *>(node.get()))
                    if (const auto alias = child.second.get(*attribute)) return *alias;
                return {};
            });
            changed |= !expression->fast_equals(*replacement);
            expression = std::move(replacement);
        }
        if (changed) {
            auto result = CurrentOrigin::with_origin(rewritten->origin(), [&] { return std::make_shared<Expand>(projections, rewritten->output(), rewritten->child()); });
            result->copy_tags_from(*rewritten);
            return {result, child.second};
        }
        return {rewritten, child.second};
    }
    if (dynamic_cast<const UnaryNode *>(plan.get()) && can_propagate_foldables(plan)) {
        auto child = propagate_foldables(plan->children()[0]);
        return {replace_foldable(plan->with_new_children({child.first}), child.second), child.second};
    }
    if (const auto *join = dynamic_cast<const Join *>(plan.get())) if (!join->left()->is_streaming() || !join->right()->is_streaming()) {
        auto left = propagate_foldables(join->left()), right = propagate_foldables(join->right());
        auto foldables = left.second.concat(right.second);
        auto rewritten = std::dynamic_pointer_cast<const Join>(replace_foldable(plan->with_new_children({left.first, right.first}), foldables));
        AttributeSet missing;
        const auto &type = rewritten->join_type();
        if (dynamic_cast<const LeftOuter *>(type.get()) || dynamic_cast<const LeftSingle *>(type.get())) missing = rewritten->right()->output_set();
        else if (dynamic_cast<const RightOuter *>(type.get())) missing = rewritten->left()->output_set();
        else if (dynamic_cast<const FullOuter *>(type.get())) missing = rewritten->left()->output_set().united(rewritten->right()->output_set());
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
} // namespace cspark::catalyst
