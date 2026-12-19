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
#include "lemo/execution/aggregate/agg_utils.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/hints.hpp"
#include "lemo/catalyst/optimizer/join_selection_helper.hpp"
namespace lemo::execution {
// Owner-local, traced planning collaborators. Implementations retain their true
// managed fields and qualify only concrete, graph-free native engine services.
class SparkPlannerBackend : public PlanningHeapObject {
protected:
    explicit SparkPlannerBackend(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    using Ptr = PlanningBorrow<const SparkPlannerBackend>;
    // Native semantic owners may prepare complete grouping/output expressions
    // before PhysicalAggregation extracts the upstream AggUtils phase layout.
    virtual PlanningBorrow<const catalyst::LogicalPlan> prepare_aggregate(const PlanningBorrow<const catalyst::LogicalPlan> &plan) const { return plan; }
    virtual SparkPlan::Ptr make_aggregate(aggregate::AggregateExecRequest) const = 0;
    virtual catalyst::Expression::Ptr normalize_key(const catalyst::Expression::Ptr &) const = 0;
    virtual catalyst::Expression::Ptr normalize_grouping_key(const catalyst::Expression::Ptr &key) const {
        return normalize_key(key);
    }
    virtual PlanningBorrow<const catalyst::Literal> default_literal(const catalyst::Expression::Ptr &) const = 0;
    virtual bool hash_key_supported(const catalyst::Expression::Ptr &) const = 0;
    // Broadcast keeps key evaluation inside the task-local Join. Unlike a
    // Shuffle key it need not be evaluated in a preceding routing Project.
    virtual bool broadcast_hash_key_supported(const catalyst::Expression::Ptr &key) const {
        return hash_key_supported(key);
    }
    static catalyst::JoinSelectionHelper::HashKeySupport broadcast_hash_key_support(PlanningOwnerAccess &access, Ptr backend);
    // A backend can limit physical candidates to the ExistenceJoin domains it executes.
    virtual bool supports_hash_existence_join() const { return true; }
    // A one-sided outer BNLJ that broadcasts the preserved side needs
    // global match tracking across all streamed partitions.
    virtual bool supports_outer_build_tracking() const { return true; }
    virtual bool orderable_keys(const catalyst::Expression::Children &) const = 0;
    virtual PlanningBorrow<const catalyst::HintErrorHandler> hint_error_handler() const = 0;
};
} // namespace lemo::execution
