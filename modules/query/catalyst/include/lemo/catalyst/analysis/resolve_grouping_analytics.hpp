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
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/catalyst/analysis/resolve_aggregate_functions.hpp"
#include "lemo/catalyst/analysis/unresolved_having.hpp"
#include "lemo/catalyst/analysis/resolve_subquery.hpp"
namespace lemo::catalyst {
class ResolveGroupingAnalytics final : public Rule<LogicalPlan>, private ColumnResolutionHelper {
public:
private:
    struct GCArgs { std::string name; GCBase base; std::tuple<cppgc::Member<const ResolveAggregateFunctions>, bool, cppgc::Member<const ResolveSubquery>> fields; };
    friend struct NodeFactory<ResolveGroupingAnalytics>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const CatalogManager>, ColumnResolutionSettings,
        PlanningBorrow<const ResolveAggregateFunctions>, bool legacy_integer_grouping_id = false,
        PlanningBorrow<const ResolveSubquery> = {});
public:
    ResolveGroupingAnalytics(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), ColumnResolutionHelper(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); ColumnResolutionHelper::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
    static bool has_grouping_function(const Expression::Ptr &);
    // Shared source rewrite for native-semantic grouping-set preparation.
    // Native binding still follows construction; this never evaluates rows.
    static Expression::Ptr replace_grouping_func(const Expression::Ptr &,
        const Expression::Children &, const Expression::Ptr &);
    static PlanningBorrow<const Aggregate> expand_grouping_aggregate(const GroupingAnalytics::Result &,
        const Aggregate::AggregateList &, const Ptr &, bool legacy_integer_grouping_id = false);
private:
    using Exprs = Expression::Children;
    using Aliases = std::vector<PlanningBorrow<const Alias>>;
    static Aliases construct_group_by_alias(const Exprs &);
    static PlanningBorrow<const Expand> construct_expand(const BaseGroupingSets::Groups &,
        const Ptr &, const Aliases &, const AttributePtr &);
    static Aggregate::AggregateList construct_aggregate_exprs(const Exprs &, const Aggregate::AggregateList &,
        const Aliases &, const Exprs &, const AttributePtr &);
    PlanningBorrow<const Aggregate> construct_aggregate(const GroupingAnalytics::Result &,
        const Aggregate::AggregateList &, const Ptr &) const;
    static Exprs find_grouping_exprs(const Ptr &);
    Ptr try_resolve_having_condition(const PlanningBorrow<const UnresolvedHaving> &,
        const PlanningBorrow<const Aggregate> &, const GroupingAnalytics::Result &) const;
    PlanningBorrow<const ResolveAggregateFunctions> aggregate_functions() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    bool integer_grouping_id() const { return fields_.get<1>(); }
    PlanningBorrow<const ResolveSubquery> subqueries() const { auto access = CurrentAccess::get(); return access.local(fields_.get<2>()); }
    PlanningFields<cppgc::Member<const ResolveAggregateFunctions>, bool, cppgc::Member<const ResolveSubquery>> fields_;
};
} // namespace lemo::catalyst
