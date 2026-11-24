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
#include "cspark/catalyst/optimizer/collapse_repartition.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr CollapseRepartition::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null repartition collapse plan");
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_any_pattern({TreePattern::REPARTITION_OPERATION,TreePattern::REBALANCE_PARTITIONS});
    },rule_id(),[](const Ptr &node)->std::optional<Ptr> {
        const auto &child=node->children();
        if (child.empty()) return {};
        const auto *operation=dynamic_cast<const RepartitionOperation *>([&] { const auto planning_checked_borrow = child.front(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (const auto *r=dynamic_cast<const Repartition *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (!operation) return {};
            if (!r->shuffle() && operation->shuffle()) return r->num_partitions()>=operation->num_partitions()?child.front():node;
            return r->with_new_children({operation->child()});
        }
        const auto *sort=dynamic_cast<const Sort *>([&] { const auto planning_checked_borrow = child.front(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (dynamic_cast<const RepartitionByExpression *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (operation || (sort && sort->global())) return node->with_new_children(child.front()->children().to_vector());
        } else if (dynamic_cast<const RebalancePartitions *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (operation || sort || dynamic_cast<const RebalancePartitions *>([&] { const auto planning_checked_borrow = child.front(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return node->with_new_children(child.front()->children().to_vector());
        }
        return {};
    });
}
} // namespace cspark::catalyst
