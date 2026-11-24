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
template<class PhysicalPlan> class GenericStrategy : public execution::PlanningHeapObject {
    static_assert(std::is_base_of<TreeNode<PhysicalPlan>,PhysicalPlan>::value,"PhysicalPlan must use the permanent TreeNode family");
public:
    using PhysicalPtr=typename PhysicalPlan::Ptr;
    using Candidates=std::vector<PhysicalPtr>;
    explicit GenericStrategy(PlanningOwnerAccess &access) noexcept : execution::PlanningHeapObject(access) {}
    virtual ~GenericStrategy()=default;
    virtual Candidates apply(const LogicalPlan::Ptr &) const=0;
protected:
    virtual PhysicalPtr plan_later(const LogicalPlan::Ptr &) const=0;
};
template<class PhysicalPlan> class QueryPlanner : public execution::PlanningHeapObject {
    static_assert(std::is_base_of<TreeNode<PhysicalPlan>,PhysicalPlan>::value,"PhysicalPlan must use the permanent TreeNode family");
public:
    using PhysicalPtr=typename PhysicalPlan::Ptr;
    using StrategyPtr=PlanningBorrow<const GenericStrategy<PhysicalPlan>>;
    using Plans=PlanningIterator<PhysicalPtr>;
    using Placeholders=std::vector<std::pair<PhysicalPtr,LogicalPlan::Ptr>>;
    explicit QueryPlanner(PlanningOwnerAccess &access) noexcept : execution::PlanningHeapObject(access) {}
    virtual ~QueryPlanner()=default;
    virtual std::vector<StrategyPtr> strategies() const=0;
    virtual Plans plan(const LogicalPlan::Ptr &logical) const {
        if (!logical) throw std::invalid_argument("null logical plan for QueryPlanner");
        auto access = execution::CurrentAccess::get();
        using Self = PlanningBorrow<const QueryPlanner<PhysicalPlan>>;
        const auto self = execution::CurrentAccess::local_self(*this);
        auto candidates=PlanningIterator<StrategyPtr>::from_values(access,strategies()).template flat_map<PhysicalPtr>(
            access, std::tuple<LogicalPlan::Ptr>{logical},
            +[](PlanningOwnerAccess &owner, const std::tuple<LogicalPlan::Ptr> &captures, const StrategyPtr &strategy) {
                if (!strategy) throw std::invalid_argument("null planning strategy");
                return Plans::from_values(owner,strategy->apply(std::get<0>(captures)));
            });
        auto plans=candidates.template flat_map<PhysicalPtr>(access,std::tuple<Self>{self},
            +[](PlanningOwnerAccess &owner, const std::tuple<Self> &captures, const PhysicalPtr &candidate) {
                const auto &planner=std::get<0>(captures);
                if (!candidate) throw std::invalid_argument("null physical candidate");
                const auto placeholders=planner->collect_placeholders(candidate);
                if (placeholders.empty()) return Plans::singleton(owner,candidate);
                auto expanded=Plans::singleton(owner,candidate);
                for (const auto &entry:placeholders) {
                    if (!entry.first || !entry.second) throw std::invalid_argument("null planning placeholder pair");
                    // One actual child cursor per placeholder: later parents
                    // observe the same consumed cursor, never a cartesian replay.
                    auto child_plans=planner->plan(entry.second);
                    using Expansion=std::tuple<Plans,PhysicalPtr>;
                    expanded=expanded.template flat_map<PhysicalPtr>(owner,Expansion{child_plans,entry.first},
                        +[](PlanningOwnerAccess &inner, const Expansion &state, const PhysicalPtr &with_placeholders) {
                            using Replacement=std::tuple<PhysicalPtr,PhysicalPtr>;
                            return std::get<0>(state).template map<PhysicalPtr>(inner,
                                Replacement{with_placeholders,std::get<1>(state)},
                                +[](PlanningOwnerAccess &, const Replacement &replacement, const PhysicalPtr &child_plan) {
                                    return std::get<0>(replacement)->transform_up([&](const PhysicalPtr &node)->std::optional<PhysicalPtr> {
                                        if (node.get()==std::get<1>(replacement).get()) return child_plan;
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
