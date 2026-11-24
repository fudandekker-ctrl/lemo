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
#include "cspark/catalyst/analysis/collation_rules_runner.hpp"
#include "cspark/catalyst/analysis/star.hpp"
#include "cspark/catalyst/analysis/resolve_references_in_aggregate.hpp"
#include "cspark/catalyst/analysis/resolve_references_in_sort.hpp"
namespace cspark::catalyst {
class ResolveReferences final : public Rule<LogicalPlan>, public ColumnResolutionHelper {
public:
private:
    using Fields = PlanningFields<cppgc::Member<const ResolveReferencesInAggregate>, cppgc::Member<const ResolveReferencesInSort>, cppgc::Member<const CollationRulesRunner>, bool>;
    struct GCArgs { std::string name; GCBase base; std::tuple<cppgc::Member<const ResolveReferencesInAggregate>, cppgc::Member<const ResolveReferencesInSort>, cppgc::Member<const CollationRulesRunner>, bool> fields; };
    friend struct NodeFactory<ResolveReferences>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const CatalogManager>, ColumnResolutionSettings,
        PlanningBorrow<const CollationRulesRunner> = {}, bool run_collation = true, bool group_by_aliases = true);
public:
    ResolveReferences(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), ColumnResolutionHelper(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); ColumnResolutionHelper::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
    Ptr do_apply(const Ptr &) const;
    bool has_conflicting_attrs(const Ptr &) const;
    bool contains_star(const Expression::Children &) const;
    Expression::Ptr expand_star_expression(const Expression::Ptr &, const LogicalPlan::Ptr &) const;
private:
    std::vector<LogicalPlan::Named> expand(const Star &, const LogicalPlan::Ptr &) const;
    std::vector<LogicalPlan::Named> build_expanded_project_list(const std::vector<LogicalPlan::Named> &, const LogicalPlan::Ptr &) const;
    PlanningBorrow<const ResolveReferencesInAggregate> aggregate_resolver() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningBorrow<const ResolveReferencesInSort> sort_resolver() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
    PlanningBorrow<const CollationRulesRunner> collation() const { auto access = CurrentAccess::get(); return access.local(fields_.get<2>()); }
    bool run_collation() const { return fields_.get<3>(); }
    Fields fields_;
};
} // namespace cspark::catalyst
