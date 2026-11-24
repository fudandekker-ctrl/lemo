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
#include "cspark/catalyst/analysis/column_resolution_helper.hpp"
#include "cspark/catalyst/expressions/alias_helper.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
// Source virtual rule, owned by ResolveReferences rather than an independent batch.
class ResolveReferencesInAggregate final : public execution::PlanningHeapObject, public ColumnResolutionHelper, private AliasHelper {
public:
private:
    struct GCArgs { GCBase base; std::tuple<bool> fields; };
    friend struct NodeFactory<ResolveReferencesInAggregate>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const CatalogManager> catalog, ColumnResolutionSettings settings, bool aliases = true) {
        return {prepare_base(access, std::move(catalog), std::move(settings)), {aliases}};
    }
public:
    ResolveReferencesInAggregate(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), ColumnResolutionHelper(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); ColumnResolutionHelper::Trace(visitor); fields_.Trace(visitor); }
    PlanningBorrow<const Aggregate> apply(const PlanningBorrow<const Aggregate> &) const;
    static void check_unresolved_group_by_all(const LogicalPlan::Ptr &);
private:
    using Expressions = Expression::Children;
    using SelectList = Aggregate::AggregateList;
    Expressions resolve_group_by_alias(const SelectList &, const Expressions &) const;
    Expressions resolve_group_by_all(const SelectList &, const Expressions &) const;
    static std::optional<Expressions> expand_group_by_all(const SelectList &);
    static bool is_group_by_all(const Expressions &);
    static bool contains_attribute(const Expression::Ptr &);
    bool group_by_aliases() const { return fields_.get<0>(); }
    PlanningFields<bool> fields_;
};
} // namespace cspark::catalyst
