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
#include "lemo/catalyst/analysis/column_resolution_helper.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
namespace lemo::catalyst {
// Source virtual rule owned by ResolveReferences, not an independent rule batch.
class ResolveReferencesInSort final : public execution::PlanningHeapObject, public ColumnResolutionHelper {
public:
private:
    struct GCArgs { GCBase base;  };
    friend struct NodeFactory<ResolveReferencesInSort>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const CatalogManager> catalog, ColumnResolutionSettings settings) {
        return {prepare_base(access, std::move(catalog), std::move(settings))};
    }
public:
    ResolveReferencesInSort(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), ColumnResolutionHelper(access, std::move(args.base)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); ColumnResolutionHelper::Trace(visitor); }

    LogicalPlan::Ptr apply(const PlanningBorrow<const Sort> &) const;
    // PG has already resolved source occurrences. Share Spark's propagation and
    // final projection without resolving those identities by display name again.
    static LogicalPlan::Ptr apply_bound(const PlanningBorrow<const Sort> &);
private:
    static LogicalPlan::Ptr project_original_output(const PlanningBorrow<const Sort> &,
        SortOrder::Ordering, const LogicalPlan::Ptr &);
    SortOrder::Ordering resolve_order_by_all(bool global, const LogicalPlan::Ptr &, const SortOrder::Ordering &) const;
};
} // namespace lemo::catalyst
