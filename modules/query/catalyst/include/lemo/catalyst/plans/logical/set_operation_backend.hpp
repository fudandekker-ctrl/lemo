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
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
namespace lemo::catalyst {
// Query-owned binding only. Native functions/casts retain computational authority.
class SetOperationBackend : public execution::PlanningHeapObject {
protected:
    explicit SetOperationBackend(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~SetOperationBackend() = default;
    virtual void validate_all_keys(const LogicalPlan::Attributes &) const = 0;
    virtual PlanningBorrow<const AggregateFunction> first(Expression::Ptr) const = 0;
    virtual PlanningBorrow<const AggregateFunction> sum(Expression::Ptr) const = 0;
    virtual PlanningBorrow<const AggregateFunction> count(Expression::Ptr) const = 0;
    virtual Expression::Ptr checked_replication_count(Expression::Ptr) const = 0;
    virtual PlanningBorrow<const BinaryComparison> comparison(PlanningBorrow<const BinaryComparison>) const = 0;
};
} // namespace lemo::catalyst
