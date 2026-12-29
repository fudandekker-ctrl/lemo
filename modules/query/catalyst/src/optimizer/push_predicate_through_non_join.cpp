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
#include "lemo/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "lemo/catalyst/plans/logical/native_scalar_eval.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/plans/logical/event_time_watermark.hpp"
#include "lemo/catalyst/plans/logical/pivot.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
namespace lemo::catalyst {
namespace {
Expression::Children appended(Expression::Children first, const Expression::Children &second) {
    first.insert(first.end(), second.begin(), second.end()); return first;
}
}
Expression::Ptr PushPredicateThroughNonJoin::conjunction(const Expression::Children &conditions) const {
    if (conditions.empty()) throw std::logic_error("empty pushed predicate conjunction");
    auto result = conditions.front();
    for (size_t i = 1; i < conditions.size(); ++i) result = [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, result, conditions[i], options_value()); }();
    return result;
}
LogicalPlan::Ptr PushPredicateThroughNonJoin::residual(const Expression::Children &conditions, const Ptr &plan) const {
    return conditions.empty() ? plan : [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, conjunction(conditions), plan); }();
}
bool PushPredicateThroughNonJoin::can_push_through_condition(const LogicalPlan &plan, const Expression::Ptr &condition) {
    const auto attributes = plan.output_set();
    return !condition->exists([&](const Expression::Ptr &expression) {
        const auto subquery = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(expression);
        return subquery && !subquery->plan()->output_set().intersect(attributes).empty();
    });
}
bool PushPredicateThroughNonJoin::can_push_through(const UnaryNode &plan) {
    return dynamic_cast<const Distinct *>(&plan) ||
        dynamic_cast<const Generate *>(&plan) || dynamic_cast<const Pivot *>(&plan) ||
        dynamic_cast<const RepartitionByExpression *>(&plan) || dynamic_cast<const Repartition *>(&plan) ||
        dynamic_cast<const RebalancePartitions *>(&plan) ||
        dynamic_cast<const NativeScalarEval *>(&plan) ||
        dynamic_cast<const Sort *>(&plan) || dynamic_cast<const Expand *>(&plan);
}
std::optional<LogicalPlan::Ptr> PushPredicateThroughNonJoin::apply_locally(const Ptr &node) const {
    if (!node) throw std::invalid_argument("null local PushPredicateThroughNonJoin plan");
    const auto filter = CurrentAccess::get().cast<const Filter>(node);
    if (!filter) return {};
    const auto &condition = filter->condition(); const auto &child = filter->child();
    if (const auto project = CurrentAccess::get().cast<const Project>(child)) {
        const auto &fields = project->project_list().to_vector();
        if (std::all_of(fields.begin(), fields.end(), [](const auto &field) { return field->deterministic(); }) &&
            can_push_through_condition(*project->child(), condition)) {
            const auto aliases = get_alias_map(*project);
            return project->with_new_children({[&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, replace_alias(condition, aliases), project->child()); }()});
        }
    }
    if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(child)) {
        const auto &fields = aggregate->aggregate_expressions();
        if (std::all_of(fields.begin(), fields.end(), [](const auto &field) { return field->deterministic(); }) &&
            !aggregate->grouping_expressions().empty()) {
            // A non-binary group may return one original spelling. Evaluating
            // LENGTH (or any other raw-value predicate) on each input row
            // before choosing this representative can change the group count.
            if (const auto keys = CurrentAccess::get().local(fields_.get<1>())) {
                for (const auto &group : aggregate->grouping_expressions()) {
                    if (group->data_type().id() == duckdb::LogicalTypeId::VARCHAR &&
                        !keys->is_binary_stable(AnnotatedType(group->data_type(), group->type_annotations())))
                        return {};
                }
            }
            const auto aliases = get_alias_map(*aggregate);
            Expression::Children push_down, stay_up;
            for (const auto &part : split_conjunctive_predicates(condition)) {
                // Source expands the alias even before testing determinism.
                const auto replaced = replace_alias(part, aliases);
                const bool push = part->deterministic() && !part->references().empty() &&
                    replaced->references().subset_of(aggregate->child()->output_set());
                (push ? push_down : stay_up).push_back(part);
            }
            if (push_down.empty()) return node;
            const auto replaced = replace_alias(conjunction(push_down), aliases);
            const auto next = aggregate->with_new_children({[&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, replaced, aggregate->child()); }()});
            return residual(stay_up, next);
        }
    }
    if (const auto window = CurrentAccess::get().cast<const Window>(child)) {
        const auto &partition = window->partition_spec();
        if (std::all_of(partition.begin(), partition.end(), [](const auto &e) { return CurrentAccess::get().cast<const AttributeReference>(e); })) {
            std::vector<AttributeSet> references;
            for (const auto &part : partition) references.push_back(part->references());
            const auto partition_attributes = AttributeSet::from_attribute_sets(references);
            Expression::Children candidates, nondeterministic, push_down, rest;
            for (const auto &part : split_conjunctive_predicates(condition))
                (part->deterministic() ? candidates : nondeterministic).push_back(part);
            for (const auto &part : candidates)
                (part->references().subset_of(partition_attributes) ? push_down : rest).push_back(part);
            if (push_down.empty()) return node;
            const auto next = window->with_new_children({[&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, conjunction(push_down), window->child()); }()});
            return residual(appended(std::move(rest), nondeterministic), next);
        }
    }
    if (const auto union_plan = CurrentAccess::get().cast<const Union>(child)) {
        Expression::Children push_down, stay_up;
        const auto blocked = union_plan->incompatible_pushdown_attributes();
        for (const auto &part : split_conjunctive_predicates(condition)) {
            const bool safe = part->deterministic() && part->references().intersect(blocked).empty();
            (safe ? push_down : stay_up).push_back(part);
        }
        if (push_down.empty()) return node;
        const auto push_condition = conjunction(push_down);
        const auto output = union_plan->output();
        LogicalPlan::Children children;
        for (const auto &grandchild : union_plan->children()) {
            const auto replaced = push_condition->transform([&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
                const auto attribute = CurrentAccess::get().cast<const Attribute>(expression);
                if (!attribute) return {};
                for (size_t i = 0; i < output.size(); ++i)
                    if (output[i]->expr_id() == attribute->expr_id()) return grandchild->output().at(i);
                return {};
            });
            if (!replaced->references().subset_of(grandchild->output_set())) throw std::logic_error("Union pushed predicate references escaped child");
            children.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, replaced, grandchild); }());
        }
        return residual(stay_up, union_plan->with_new_children(std::move(children)));
    }
    if (const auto watermark = CurrentAccess::get().cast<const EventTimeWatermark>(child)) {
        Expression::Children push_down, stay_up;
        for (const auto &part : split_conjunctive_predicates(condition))
            (part->deterministic() && !part->references().contains(*watermark->event_time())
                ? push_down : stay_up).push_back(part);
        if (push_down.empty()) return node;
        auto access = CurrentAccess::get();
        const auto next = watermark->with_new_children({NodeFactory<Filter>::make(access,
            conjunction(push_down), watermark->child())});
        return residual(stay_up, next);
    }
    if (const auto unary = CurrentAccess::get().cast<const UnaryNode>(child)) {
        if (can_push_through(*unary) && [&] { const auto planning_range_0 = unary->expressions(); return std::all_of(planning_range_0.begin(), planning_range_0.end(), [](const auto &e) { return e->deterministic(); }); }()) {
            Expression::Children candidates, nondeterministic, push_down, rest;
            for (const auto &part : split_conjunctive_predicates(condition))
                (part->deterministic() ? candidates : nondeterministic).push_back(part);
            for (const auto &part : candidates)
                (part->references().subset_of(unary->child()->output_set()) ? push_down : rest).push_back(part);
            if (push_down.empty()) return node;
            const auto next = unary->with_new_children({[&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, conjunction(push_down), unary->child()); }()});
            return residual(appended(std::move(rest), nondeterministic), next);
        }
    }
    return {};
}
LogicalPlan::Ptr PushPredicateThroughNonJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null PushPredicateThroughNonJoin plan");
    return plan->transform([&](const Ptr &node) { return apply_locally(node); });
}
} // namespace lemo::catalyst
