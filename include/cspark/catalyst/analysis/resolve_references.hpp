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
    ResolveReferences(std::shared_ptr<CatalogManager>, ColumnResolutionSettings,
        std::shared_ptr<const CollationRulesRunner> = {}, bool run_collation_before_alias_assignment = true, bool group_by_aliases = true);
    Ptr apply(const Ptr &) const override;
    Ptr do_apply(const Ptr &) const;
    bool has_conflicting_attrs(const Ptr &) const;
    bool contains_star(const Expression::Children &) const;
    Expression::Ptr expand_star_expression(const Expression::Ptr &, const LogicalPlan::Ptr &) const;
private:
    std::vector<LogicalPlan::Named> expand(const Star &, const LogicalPlan::Ptr &) const;
    std::vector<LogicalPlan::Named> build_expanded_project_list(const std::vector<LogicalPlan::Named> &, const LogicalPlan::Ptr &) const;
    const ResolveReferencesInAggregate resolve_references_in_aggregate_;
    const ResolveReferencesInSort resolve_references_in_sort_;
    const std::shared_ptr<const CollationRulesRunner> collation_;
    const bool run_collation_;
};
} // namespace cspark::catalyst
