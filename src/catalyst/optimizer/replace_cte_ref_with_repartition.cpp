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
// Fixed Spark 4.0.1 ReplaceCTERefWithRepartition.scala.
#include "cspark/catalyst/optimizer/replace_cte_ref_with_repartition.hpp"
#include "cspark/catalyst/analysis/deduplicate_relations.hpp"
#include "cspark/catalyst/plans/logical/subquery.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr ReplaceCTERefWithRepartition::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ReplaceCTERefWithRepartition plan");
    if (dynamic_cast<const Subquery *>(plan.get())) return plan;
    CTEMap map;
    return replace_with_repartition(plan, map);
}
bool ReplaceCTERefWithRepartition::can_skip_extra_repartition(const Ptr &plan) {
    return dynamic_cast<const RepartitionOperation *>(plan.get()) || dynamic_cast<const RebalancePartitions *>(plan.get());
}
LogicalPlan::Ptr ReplaceCTERefWithRepartition::replace_with_repartition(const Ptr &plan, CTEMap &map) const {
    if (const auto *with = dynamic_cast<const WithCTE *>(plan.get())) {
        for (const auto &definition : with->cte_defs()) {
            const auto inlined = replace_with_repartition(definition->child(), map);
            const Ptr replacement = can_skip_extra_repartition(inlined) || definition->under_subquery()
                ? inlined : std::make_shared<RepartitionByExpression>(LogicalPlan::Expressions{}, inlined,
                    std::nullopt, std::nullopt, options_value());
            map.insert_or_assign(definition->id(), replacement);
        }
        return replace_with_repartition(with->plan(), map);
    }
    if (const auto *ref = dynamic_cast<const CTERelationRef *>(plan.get())) {
        const auto &definition = map.at(ref->cte_id());
        if (ref->output_set() == definition->output_set()) return definition;
        const auto renewed = [&] { auto access = CurrentAccess::get(); return NodeFactory<DeduplicateRelations>::make(access); }()->apply(std::make_shared<Join>(definition, definition, JoinType::parse("inner")))->children().at(1);
        const auto targets = ref->output(), sources = renewed->output();
        Project::ProjectList projection;
        for (size_t i = 0; i < std::min(targets.size(), sources.size()); ++i)
            projection.push_back(std::make_shared<Alias>(sources[i], targets[i]->name(), targets[i]->expr_id()));
        return std::make_shared<Project>(std::move(projection), renewed);
    }
    if (!plan->tree_pattern_bits().contains_pattern(TreePattern::CTE)) return plan;
    LogicalPlan::Children children;
    for (const auto &child : plan->children()) children.push_back(replace_with_repartition(child, map));
    return plan->with_new_children(std::move(children))->transform_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_all_patterns({TreePattern::PLAN_EXPRESSION, TreePattern::CTE});
    }, unknown_rule_id, [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (const auto *subquery = dynamic_cast<const SubqueryExpression<LogicalPlan> *>(expression.get()))
            return subquery->with_new_plan(replace_with_repartition(subquery->plan(), map));
        return {};
    });
}
} // namespace cspark::catalyst
