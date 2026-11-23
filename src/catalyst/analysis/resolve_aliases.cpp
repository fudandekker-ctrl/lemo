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
#include "cspark/catalyst/analysis/resolve_aliases.hpp"
#include "cspark/catalyst/analysis/alias_resolution.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/pivot.hpp"
#include "cspark/catalyst/plans/logical/unpivot.hpp"

namespace cspark::catalyst {
LogicalPlan::Ptr ResolveAliases::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null alias resolution plan");
    auto prepared = run_collation_ ? collation_->apply(plan) : plan;
    return prepared->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::UNRESOLVED_ALIAS);
    }, rule_id(), [&](const Ptr &p) { return apply_locally(p); });
}
std::optional<LogicalPlan::Ptr> ResolveAliases::apply_locally(const Ptr &plan) const {
    if (const auto *aggregate = dynamic_cast<const Aggregate *>(plan.get()); aggregate &&
        aggregate->child()->resolved() && AliasResolution::has_unresolved_alias(aggregate->aggregate_expressions())) {
        // Fixed source constructs Aggregate with its default hint here.
        return std::make_shared<Aggregate>(aggregate->grouping_expressions(),
            AliasResolution::assign_aliases(aggregate->aggregate_expressions()), aggregate->child());
    }
    if (const auto *pivot = dynamic_cast<const Pivot *>(plan.get()); pivot && pivot->child()->resolved() &&
        pivot->group_by_expressions() && AliasResolution::has_unresolved_alias(*pivot->group_by_expressions())) {
        return std::make_shared<Pivot>(AliasResolution::assign_aliases(*pivot->group_by_expressions()), pivot->pivot_column(),
            pivot->pivot_values(), pivot->aggregates(), pivot->child());
    }
    if (const auto *unpivot = dynamic_cast<const Unpivot *>(plan.get()); unpivot && unpivot->child()->resolved()) {
        const auto has_unresolved = [&] {
            if (unpivot->ids() && AliasResolution::has_unresolved_alias(*unpivot->ids())) return true;
            if (unpivot->values()) for (const auto &row : *unpivot->values())
                if (AliasResolution::has_unresolved_alias(row)) return true;
            return false;
        };
        if (has_unresolved()) {
            auto ids = unpivot->ids();
            auto values = unpivot->values();
            if (ids) *ids = AliasResolution::assign_aliases(*ids);
            if (values) for (auto &row : *values) row = AliasResolution::assign_aliases(row);
            return std::make_shared<Unpivot>(std::move(ids), std::move(values), unpivot->aliases(),
                unpivot->variable_column_name(), unpivot->value_column_names(), unpivot->child());
        }
    }
    if (const auto *project = dynamic_cast<const Project *>(plan.get()); project && project->child()->resolved() &&
        AliasResolution::has_unresolved_alias(project->project_list())) {
        return std::make_shared<Project>(AliasResolution::assign_aliases(project->project_list()), project->child(), project->projection_options());
    }
    if (const auto *metrics = dynamic_cast<const CollectMetrics *>(plan.get()); metrics && metrics->child()->resolved() &&
        AliasResolution::has_unresolved_alias(metrics->metrics())) {
        return std::make_shared<CollectMetrics>(metrics->name(), AliasResolution::assign_aliases(metrics->metrics()),
            metrics->child(), metrics->dataframe_id());
    }
    return {};
}
} // namespace cspark::catalyst
