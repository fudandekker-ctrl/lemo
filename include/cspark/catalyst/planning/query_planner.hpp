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
#pragma once
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/util/iterator.hpp"
#include <type_traits>
namespace cspark::catalyst {
template<class PhysicalPlan> class GenericStrategy {
    static_assert(std::is_base_of<TreeNode<PhysicalPlan>,PhysicalPlan>::value,"PhysicalPlan must use the permanent TreeNode family");
public:
    using PhysicalPtr=typename PhysicalPlan::Ptr;
    using Candidates=std::vector<PhysicalPtr>;
    virtual ~GenericStrategy()=default;
    virtual Candidates apply(const LogicalPlan::Ptr &) const=0;
protected:
    virtual PhysicalPtr plan_later(const LogicalPlan::Ptr &) const=0;
};
template<class PhysicalPlan> class QueryPlanner : public std::enable_shared_from_this<QueryPlanner<PhysicalPlan>> {
    static_assert(std::is_base_of<TreeNode<PhysicalPlan>,PhysicalPlan>::value,"PhysicalPlan must use the permanent TreeNode family");
public:
    using PhysicalPtr=typename PhysicalPlan::Ptr;
    using StrategyPtr=std::shared_ptr<const GenericStrategy<PhysicalPlan>>;
    using Plans=Iterator<PhysicalPtr>;
    using Placeholders=std::vector<std::pair<PhysicalPtr,LogicalPlan::Ptr>>;
    virtual ~QueryPlanner()=default;
    virtual std::vector<StrategyPtr> strategies() const=0;
    virtual Plans plan(const LogicalPlan::Ptr &logical) const {
        if (!logical) throw std::invalid_argument("null logical plan for QueryPlanner");
        // Source closures keep their planner alive. The C++ planner must be
        // shared-owned before planning; returned lazy cursors retain that owner.
        const auto self=this->shared_from_this();
        auto candidates=Iterator<StrategyPtr>::from_values(strategies()).template flat_map<PhysicalPtr>(
            [logical](const StrategyPtr &strategy) {
                if (!strategy) throw std::invalid_argument("null planning strategy");
                return Plans::from_values(strategy->apply(logical));
            });
        auto plans=candidates.template flat_map<PhysicalPtr>([self](const PhysicalPtr &candidate) {
            if (!candidate) throw std::invalid_argument("null physical candidate");
            const auto placeholders=self->collect_placeholders(candidate);
            if (placeholders.empty()) return Plans::singleton(candidate);
            auto expanded=Plans::singleton(candidate);
            for (const auto &entry:placeholders) {
                if (!entry.first || !entry.second) throw std::invalid_argument("null planning placeholder pair");
                // This child cursor is created once per placeholder, outside
                // the outer flatMap, exactly as in fixed QueryPlanner.scala.
                // Do not replace it with a replayable cartesian-product view.
                auto child_plans=self->plan(entry.second);
                expanded=expanded.template flat_map<PhysicalPtr>([child_plans,placeholder=entry.first](const PhysicalPtr &with_placeholders) {
                    return child_plans.template map<PhysicalPtr>([with_placeholders,placeholder](const PhysicalPtr &child_plan) {
                        return with_placeholders->transform_up([&](const PhysicalPtr &node)->std::optional<PhysicalPtr> {
                            if (node.get()==placeholder.get()) return child_plan;
                            return {};
                        });
                    });
                });
            }
            return expanded;
        });
        auto pruned=prune_plans(std::move(plans));
        // Source assert(hasNext) verifies availability. A mapped placeholder
        // replacement remains deferred until next(), as in Scala Iterator.map.
        if (!pruned.has_next()) throw std::logic_error("No plan for "+logical->tree_string());
        return pruned;
    }
protected:
    virtual Placeholders collect_placeholders(const PhysicalPtr &) const=0;
    virtual Plans prune_plans(Plans) const=0;
};
} // namespace cspark::catalyst
