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
#include "lemo/catalyst/optimizer/replace_cte_ref_with_repartition.hpp"
#include "lemo/catalyst/analysis/deduplicate_relations.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include <algorithm>
namespace lemo::catalyst {
namespace {
bool integral_cte_shuffle_output(const LogicalPlan::Ptr &plan) {
    const auto output = plan->output();
    return !output.empty() && std::all_of(output.begin(), output.end(), [](const auto &attribute) {
        const auto type = attribute->data_type().id();
        return type == duckdb::LogicalTypeId::TINYINT || type == duckdb::LogicalTypeId::SMALLINT ||
            type == duckdb::LogicalTypeId::INTEGER || type == duckdb::LogicalTypeId::BIGINT;
    });
}
}
LogicalPlan::Ptr ReplaceCTERefWithRepartition::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ReplaceCTERefWithRepartition plan");
    if (CurrentAccess::get().cast<const Subquery>(plan)) return plan;
    CTEMap map;
    return replace_with_repartition(plan, map);
}
bool ReplaceCTERefWithRepartition::can_skip_extra_repartition(const Ptr &plan) {
    return CurrentAccess::get().cast<const RepartitionOperation>(plan) || CurrentAccess::get().cast<const RebalancePartitions>(plan);
}
LogicalPlan::Ptr ReplaceCTERefWithRepartition::replace_with_repartition(const Ptr &plan, CTEMap &map) const {
    if (const auto with = CurrentAccess::get().cast<const WithCTE>(plan)) {
        for (const auto &definition : with->cte_defs()) {
            const auto inlined = replace_with_repartition(definition->child(), map);
            auto access = CurrentAccess::get();
            const bool native_materialized = fields_.get<1>();
            Ptr replacement = inlined;
            // Native RoundRobin sorts each producer's output before routing.
            // Qualify only ordinary signed integer Union outputs here.
            if (native_materialized && !(definition->materialized() && access.cast<const Union>(inlined) &&
                    options_value().num_shuffle_partitions > 1 && inlined->deterministic() &&
                    integral_cte_shuffle_output(inlined))) {
                replacement = NodeFactory<Repartition>::make(access, 1, true, inlined);
            } else if (!can_skip_extra_repartition(inlined) && (native_materialized || !definition->under_subquery())) {
                replacement = NodeFactory<RepartitionByExpression>::make(access, LogicalPlan::Expressions{}, inlined,
                    std::nullopt, std::nullopt, options_value());
            }
            if (fields_.get<1>()) replacement->set_tag_value(NATIVE_CTE_ID, definition->id());
            map.insert_or_assign(definition->id(), replacement);
        }
        return replace_with_repartition(with->plan(), map);
    }
    if (const auto ref = CurrentAccess::get().cast<const CTERelationRef>(plan)) {
        const auto &definition = map.at(ref->cte_id());
        if (ref->output_set() == definition->output_set()) return definition;
        const auto renewed = [&] { auto access = CurrentAccess::get(); return NodeFactory<DeduplicateRelations>::make(access); }()->apply([&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, definition, definition, JoinType::parse("inner")); }())->children()[1];
        const auto targets = ref->output(), sources = renewed->output();
        Project::ProjectList projection;
        for (size_t i = 0; i < std::min(targets.size(), sources.size()); ++i)
            projection.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, sources[i], targets[i]->name(), targets[i]->expr_id()); }());
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(projection), renewed); }();
    }
    if (!plan->tree_pattern_bits().contains_pattern(TreePattern::CTE)) return plan;
    LogicalPlan::Children children;
    for (const auto &child : plan->children()) children.push_back(replace_with_repartition(child, map));
    return plan->with_new_children(std::move(children))->transform_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_all_patterns({TreePattern::PLAN_EXPRESSION, TreePattern::CTE});
    }, unknown_rule_id, [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (const auto subquery = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(expression))
            return subquery->with_new_plan(replace_with_repartition(subquery->plan(), map));
        return {};
    });
}
} // namespace lemo::catalyst
