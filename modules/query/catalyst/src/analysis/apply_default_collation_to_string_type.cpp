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
#include "lemo/catalyst/analysis/apply_default_collation_to_string_type.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/plans/logical/view.hpp"
namespace lemo::catalyst {
void ApplyDefaultCollationToStringType::check_native_read_domain(const Ptr &plan) {
    plan->foreach([](const Ptr &node) {
        // Source root DDL dispatch and AlterColumns preprocessing require
        // metadata roles not represented by this read-query adapter. Refuse
        // commands as a domain boundary rather than guessing from node names.
        if (dynamic_cast<const Command *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
            throw UnsupportedAnalysisPath("ApplyDefaultCollationToStringType DDL/command metadata adaptation: " + node->node_name());
        if (dynamic_cast<const View *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
            throw UnsupportedAnalysisPath("ApplyDefaultCollationToStringType View default-collation adaptation");
        for (const auto &expression : node->expressions()) expression->foreach([](const Expression::Ptr &value) {
            if (const auto subquery = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(value))
                check_native_read_domain(subquery->plan());
        });
    });
}
LogicalPlan::Ptr ApplyDefaultCollationToStringType::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ApplyDefaultCollationToStringType plan");
    // pruneRedundantAlterColumnTypes is identity in this represented domain.
    // Keep its missing DDL branch explicit instead of claiming ALTER support.
    auto access = CurrentAccess::get();
    const auto command = FieldRead<StoredCommand>::read(access, fields_.get<0>());
    const auto read_query = command ? command(plan) : std::optional<Ptr>{};
    if (!read_query) check_native_read_domain(plan);
    else if (*read_query) check_native_read_domain(*read_query);
    // Source fetchDefaultCollation's context fallback is meaningful for normal
    // SELECT roots inside view analysis too. Never silently use the None path
    // when that scope specifies a collation, including explicit binary names.
    const auto collation = AnalysisContext::get()->values().collation;
    if (collation)
        throw UnsupportedAnalysisPath("ApplyDefaultCollationToStringType native inherited collation propagation: " + *collation);
    // Source fetchDefaultCollation == None: do not copy/rebind expressions or
    // replace existing native collation, aliases, ExprIds, origin or tags.
    return plan;
}
} // namespace lemo::catalyst
