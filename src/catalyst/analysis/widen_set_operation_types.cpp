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
#include "cspark/catalyst/analysis/widen_set_operation_types.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"

namespace cspark::catalyst {
LogicalPlan::Ptr WidenSetOperationTypes::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null set-operation widening plan");
    return plan->resolve_operators_up_with_new_output([&](const Ptr &p) { return apply_locally(p); });
}
std::optional<WidenSetOperationTypes::Rewrite> WidenSetOperationTypes::apply_locally(const Ptr &plan) const {
    const auto *except = dynamic_cast<const Except *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    const auto *intersect = dynamic_cast<const Intersect *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    const auto *union_plan = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (except || intersect) {
        if (!plan->children_resolved() || plan->children()[0]->output().size() != plan->children()[1]->output().size() || plan->resolved()) return {};
    } else if (union_plan) {
        if (!union_plan->children_resolved() || union_plan->by_name()) return {};
        for (const auto &child : union_plan->children())
            if (child->output().size() != union_plan->children()[0]->output().size()) return {};
        if (union_plan->resolved()) return {};
    } else return {};
    auto children = CurrentOrigin::with_origin(plan->origin(), [&] { const auto view = plan->children(); return build_new_children(LogicalPlan::Children(view.begin(), view.end())); });
    if (children.empty()) return Rewrite{plan, {}};
    LogicalPlan::AttrMapping mapping;
    const auto before = plan->children()[0]->output(), after = children.at(0)->output();
    for (size_t i = 0; i < before.size(); ++i) mapping.emplace_back(before[i], after[i]);
    if (except) return Rewrite{[&] { auto access = CurrentAccess::get(); return NodeFactory<Except>::make(access, children.at(0), children.at(1), except->is_all(), except->options()); }(), std::move(mapping)};
    if (intersect) return Rewrite{[&] { auto access = CurrentAccess::get(); return NodeFactory<Intersect>::make(access, children.at(0), children.at(1), intersect->is_all(), intersect->options()); }(), std::move(mapping)};
    return Rewrite{[&] { auto access = CurrentAccess::get(); return NodeFactory<Union>::make(access, std::move(children), union_plan->by_name(), union_plan->allow_missing_col(), union_plan->options()); }(), std::move(mapping)};
}
LogicalPlan::Children WidenSetOperationTypes::build_new_children(const LogicalPlan::Children &children) const {
    const size_t width = children.at(0)->output().size();
    for (const auto &child : children)
        if (child->output().size() != width) throw std::invalid_argument("set-operation widening child arity");
    std::vector<std::optional<AnnotatedType>> targets;
    for (size_t i = 0; i < width; ++i) {
        if (!finder()) throw std::logic_error("native set-operation common type binding is not configured");
        std::vector<AnnotatedType> inputs;
        for (const auto &child : children) {
            const auto attribute = child->output().at(i);
            inputs.emplace_back(attribute->data_type(), attribute->type_annotations());
        }
        targets.push_back(finder()(inputs));
    }
    if (std::none_of(targets.begin(), targets.end(), [](const auto &type) { return type.has_value(); })) return {};
    LogicalPlan::Children result;
    for (const auto &child : children) result.push_back(widen_types(child, targets));
    return result;
}
LogicalPlan::Ptr WidenSetOperationTypes::widen_types(const Ptr &plan, const std::vector<std::optional<AnnotatedType>> &targets) const {
    bool changed = false;
    Project::ProjectList projected;
    const auto output = plan->output();
    for (size_t i = 0; i < output.size(); ++i) {
        const auto &attribute = output[i]; const auto &target = targets.at(i);
        if (target && !(AnnotatedType(attribute->data_type(), attribute->type_annotations()) == *target)) {
            changed = true;
            auto converted = cast(attribute, target->native_type)->with_target_annotations(target->annotations);
            projected.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, std::move(converted), attribute->name()); }());
        } else projected.push_back(attribute);
    }
    return changed ? [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(projected), plan); }() : plan;
}
} // namespace cspark::catalyst
