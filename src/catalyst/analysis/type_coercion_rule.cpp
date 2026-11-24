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
#include "cspark/catalyst/analysis/type_coercion_rule.hpp"
#include "cspark/catalyst/expressions/attribute_map.hpp"

namespace cspark::catalyst {
LogicalPlan::Ptr TypeCoercionRule::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null type coercion plan");
    const auto function = transform();
    if (!function) throw std::invalid_argument("missing type coercion transform");
    return plan->transform_up_with_before_and_after_rule_on_children([](const Ptr &p) { return !p->analyzed(); }, rule_id(),
        [&](const Ptr &before, const Ptr &after) -> std::optional<Ptr> {
            if (!after->children_resolved()) return after;
            auto propagated = before != after ? propagate_types(after) : before;
            return propagated->transform_expressions_up_with_pruning([](const TreePatternBits &) { return true; }, rule_id(), function);
        });
}
LogicalPlan::Ptr TypeCoercionRule::propagate_types(const Ptr &plan) {
    AttributeMap<AttributePtr>::Entries references;
    const auto plan_references = plan->references();
    for (const auto &attribute : plan_references.iterator())
        if (attribute->resolved()) references.emplace_back(attribute, attribute);
    const AttributeMap<AttributePtr> reference_map(std::move(references));
    AttributeMap<AttributePtr>::Entries changed;
    const auto inputs = plan->input_set();
    for (const auto &attribute : inputs.iterator()) {
        if (!attribute->resolved()) continue;
        const auto reference = reference_map.get(*attribute);
        if (reference && (!(AnnotatedType((*reference)->data_type(), (*reference)->type_annotations()) ==
            AnnotatedType(attribute->data_type(), attribute->type_annotations())) || (*reference)->nullable() != attribute->nullable()))
            changed.emplace_back(attribute, attribute);
    }
    if (changed.empty()) return plan;
    const AttributeMap<AttributePtr> input_map(std::move(changed));
    return plan->transform_expressions([&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (const auto *reference = dynamic_cast<const AttributeReference *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (auto replacement = input_map.get(*reference)) return *replacement;
        }
        return {};
    });
}
CombinedTypeCoercionRule::BaseGCArgs CombinedTypeCoercionRule::prepare_base(
    PlanningOwnerAccess &access, Rules rules, std::string name, bool testing_rules) {
    std::vector<cppgc::Member<const TypeCoercionRule>> stored;
    stored.reserve(rules.size());
    for (const auto &rule : rules) {
        if (!rule) throw std::invalid_argument("null combined type coercion rule");
        stored.push_back(access.member(rule));
    }
    return {std::move(name), testing_rules, {std::move(stored)}};
}
CombinedTypeCoercionRule::GCArgs CombinedTypeCoercionRule::prepare(
    PlanningOwnerAccess &access, Rules rules, std::string name, bool testing_rules) {
    return {prepare_base(access, std::move(rules), std::move(name), testing_rules)};
}
CombinedTypeCoercionRule::CombinedTypeCoercionRule(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : CombinedTypeCoercionRule(access, std::move(args.base)) {}
CombinedTypeCoercionRule::CombinedTypeCoercionRule(PlanningOwnerAccess &access, BaseGCArgs &&args) noexcept
    : TypeCoercionRule(access, std::move(args.rule_name), args.testing), fields_(std::move(args.fields)) {}
Expression::Rule CombinedTypeCoercionRule::transform() const {
    struct Step { PlanningBorrow<const TypeCoercionRule> owner; Expression::Rule transform; };
    std::vector<Step> transforms;
    for (const auto &rule : rules()) {
        auto transform = rule->transform();
        if (!transform) throw std::invalid_argument("missing combined type coercion transform");
        transforms.push_back({rule, std::move(transform)});
    }
    return [transforms = std::move(transforms)](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        auto current = expression;
        for (const auto &step : transforms) {
            if (auto replacement = step.transform(current)) {
                if (!*replacement) throw std::logic_error("type coercion transform returned null");
                current = *replacement;
            }
        }
        return current != expression ? std::optional<Expression::Ptr>(current) : std::nullopt;
    };
}
} // namespace cspark::catalyst
