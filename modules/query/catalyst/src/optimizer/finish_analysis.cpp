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
#include "lemo/catalyst/optimizer/finish_analysis.hpp"
#include "lemo/catalyst/optimizer/eliminate_resolved_hint.hpp"
#include "lemo/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "lemo/catalyst/expressions/pipe_operators.hpp"
#include "lemo/catalyst/analysis/eliminate_view.hpp"
#include "lemo/catalyst/optimizer/eliminate_sql_function_node.hpp"
#include "lemo/catalyst/optimizer/replace_expressions.hpp"
#include "lemo/catalyst/optimizer/rewrite_non_correlated_exists.hpp"
#include "lemo/catalyst/optimizer/pull_out_grouping_expressions.hpp"
#include "lemo/catalyst/optimizer/insert_map_sort_expression.hpp"
#include "lemo/catalyst/optimizer/replace_current_like.hpp"
#include "lemo/catalyst/optimizer/rewrite_as_of_join.hpp"
#include "lemo/catalyst/optimizer/eval_inline_tables.hpp"
#include "lemo/catalyst/optimizer/replace_transpose.hpp"
#include "lemo/catalyst/analysis/rewrite_collation_join.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
namespace lemo::catalyst {
Optimizer::FinishAnalysis::GCArgs Optimizer::FinishAnalysis::prepare(PlanningOwnerAccess &access,
    PlanningBorrow<const CatalogManager> catalog, FinishAnalysisServices services) {
    auto name = std::string("org.apache.spark.sql.catalyst.optimizer.Optimizer$FinishAnalysis");
    const auto hint_errors = services.hint_errors;
    if (!hint_errors || !services.map_sort || !services.current_time || !services.special_datetime || !services.as_of_join ||
        !services.inline_tables || !services.collation_join)
        throw std::invalid_argument("FinishAnalysis requires all native semantic services");
    const auto rules = [&] {
        return RuleList{
            [&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateResolvedHint>::make(access, hint_errors, services.pull_hints_into_subqueries); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateSubqueryAliases>::make(access); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<EliminatePipeOperators>::make(access); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateView>::make(access); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<EliminateSQLFunctionNode>::make(access); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<ReplaceExpressions>::make(access); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<RewriteNonCorrelatedExists>::make(access); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<PullOutGroupingExpressions>::make(access); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<InsertMapSortInGroupingExpressions>::make(access, services.map_sort); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<InsertMapSortInRepartitionExpressions>::make(access, services.map_sort); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<ComputeCurrentTime>::make(access, services.current_time); }(),
            [&] { auto access = CurrentAccess::get(); if (!catalog) throw UnsupportedOptimizerPath("CatalogManager unavailable"); return NodeFactory<ReplaceCurrentLike>::make(access, catalog); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<SpecialDatetimeValues>::make(access, services.special_datetime); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<RewriteAsOfJoin>::make(access, services.as_of_join); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<EvalInlineTables>::make(access, services.inline_tables); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<ReplaceTranspose>::make(access); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<RewriteCollationJoin>::make(access, services.collation_join); }()
        };
    }();
    std::vector<cppgc::Member<const Rule<LogicalPlan>>> stored_rules;
    stored_rules.reserve(rules.size());
    for (const auto &rule : rules) stored_rules.push_back(access.member(rule));
    return {std::move(name), {access.member(hint_errors), std::move(stored_rules)}};
}
LogicalPlan::Ptr Optimizer::FinishAnalysis::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null FinishAnalysis plan");
    Ptr result = plan;
    for (const auto &rule : rules()) result = rule->apply(result);
    return result->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::PLAN_EXPRESSION);
    }, unknown_rule_id, [&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        const auto subquery = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(e);
        if (!subquery) return {};
        const auto rewritten = CurrentAccess::get().cast<const Subquery>(apply(Subquery::from_expression(*subquery)));
        if (!rewritten) throw std::logic_error("FinishAnalysis lost Subquery optimization boundary");
        return subquery->with_new_plan(rewritten->child());
    });
}
} // namespace lemo::catalyst
