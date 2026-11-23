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
#include "cspark/catalyst/optimizer/prune_filters.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
namespace cspark::catalyst {
bool PruneFilters::should_apply(const Ptr &child) const {
    return options_.can_prune_streaming_subplan || !child->is_streaming();
}
LogicalPlan::Ptr PruneFilters::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null PruneFilters plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::FILTER);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto *filter = dynamic_cast<const Filter *>(node.get());
        if (!filter) return {};
        const auto &child = filter->child();
        if (const auto *literal = dynamic_cast<const Literal *>(filter->condition().get())) {
            const bool boolean = literal->data_type() == duckdb::LogicalType::BOOLEAN;
            if (boolean && !literal->value().IsNull() && literal->value().GetValue<bool>()) return child;
            if ((literal->value().IsNull() || (boolean && !literal->value().GetValue<bool>())) && should_apply(child))
                return std::make_shared<LocalRelation>(child->output(), nullptr, child->is_streaming());
        }
        Expression::Children remaining;
        bool pruned = false;
        // Keep source short-circuit order: nondeterministic conditions never read constraints.
        for (const auto &condition : split_conjunctive_predicates(filter->condition())) {
            if (condition->deterministic() && child->constraints(options_.constraints).contains(condition)) pruned = true;
            else remaining.push_back(condition);
        }
        if (!pruned) return node;
        if (remaining.empty()) return child;
        auto condition = remaining.front();
        for (size_t i = 1; i < remaining.size(); ++i) condition = std::make_shared<And>(condition, remaining[i], options_.conjunction);
        auto projection = filter->projection_options();
        projection.empty_to_null_ordering_compatible = false;
        return std::make_shared<Filter>(condition, child, projection);
    });
}
} // namespace cspark::catalyst
