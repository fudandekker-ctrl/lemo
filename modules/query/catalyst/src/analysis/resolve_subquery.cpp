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
#include "lemo/catalyst/analysis/resolve_subquery.hpp"
#include "lemo/catalyst/analysis/relation_time_travel.hpp"
#include "lemo/catalyst/analysis/unresolved_table_valued_function.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/supports_subquery.hpp"
#include <limits>
#include "lemo/catalyst/expressions/function_table_subquery_argument_expression.hpp"
namespace lemo::catalyst {
PlanningBorrow<const ResolveSubquery::Subquery> ResolveSubquery::resolve_sub_query(
    const PlanningBorrow<const Subquery> &expression, const Ptr &outer, const Rebuild &rebuild) const {
    auto plan = AnalysisContext::with_outer_plan(outer, [&] { return execute_same_context()(expression->plan()); });
    if (!plan) throw std::logic_error("Analyzer executeSameContext returned null");
    if (plan->resolved()) return rebuild(plan, SubExprUtils::get_outer_references(*plan));
    const auto pending = CurrentAccess::get().cast<const Subquery>(expression->with_new_plan(plan));
    if (!pending) throw std::logic_error("subquery withNewPlan lost subquery expression");
    return pending;
}
LogicalPlan::Ptr ResolveSubquery::resolve_sub_queries(const Ptr &plan, const Ptr &outer) const {
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::PLAN_EXPRESSION);
    }, rule_id(), [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (const auto scalar = CurrentAccess::get().cast<const ScalarSubquery>(expression); scalar && !scalar->plan()->resolved()) {
            return resolve_sub_query(scalar, outer, [&](const Ptr &p, const Expression::Children &refs) {
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<ScalarSubquery>::make(access, p, refs, scalar->expr_id()); }();
            });
        }
        if (const auto exists = CurrentAccess::get().cast<const Exists>(expression); exists && !exists->plan()->resolved()) {
            return resolve_sub_query(exists, outer, [&](const Ptr &p, const Expression::Children &refs) {
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<Exists>::make(access, p, refs, exists->expr_id()); }();
            });
        }
        if (const auto in = CurrentAccess::get().cast<const InSubquery>(expression); in && !in->query()->resolved() &&
            [&] { const auto planning_range_0 = in->values(); return std::all_of(planning_range_0.begin(), planning_range_0.end(), [](const auto &e) { return e->resolved(); }); }()) {
            auto query = resolve_sub_query(in->query(), outer, [&](const Ptr &p, const Expression::Children &refs) {
                const auto count = p->output().size();
                if (count > size_t(std::numeric_limits<int32_t>::max())) throw std::overflow_error("ListQuery column count exceeds Int32");
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<ListQuery>::make(access, p, refs, in->query()->expr_id(), int32_t(count),
                    Expression::Children{}, nullptr, in->query()->legacy_in_subquery_nullability()); }();
            });
            const auto list = CurrentAccess::get().cast<const ListQuery>(query);
            if (!list) throw std::logic_error("resolved ListQuery lost expression type");
            // Native comparison/row binding is re-established after child rewrite.
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<InSubquery>::make(access, in->values().to_vector(), list, in->legacy_in_subquery_nullability()); }();
        }
        if (const auto lateral = CurrentAccess::get().cast<const LateralSubquery>(expression); lateral && !lateral->plan()->resolved()) {
            return resolve_sub_query(lateral, outer, [&](const Ptr &p, const Expression::Children &refs) {
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<LateralSubquery>::make(access, p, refs, lateral->expr_id()); }();
            });
        }
        if (const auto argument = CurrentAccess::get().cast<const FunctionTableSubqueryArgumentExpression>(expression);
                argument && !argument->plan()->resolved()) {
            return resolve_sub_query(argument, outer, [&](const Ptr &p, const Expression::Children &refs) {
                return argument->with_plan_and_outer_attrs(p, refs);
            });
        }
        return {};
    });
}
LogicalPlan::Ptr ResolveSubquery::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null subquery resolution plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::PLAN_EXPRESSION);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto lateral = CurrentAccess::get().cast<const LateralJoin>(node); lateral && lateral->left()->resolved()) {
            return resolve_sub_queries(node, [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList{}, lateral->left()); }());
        }
        if (CurrentAccess::get().cast<const UnaryNode>(node) && node->children_resolved()) return resolve_sub_queries(node, node);
        if (CurrentAccess::get().cast<const RelationTimeTravel>(node)) return resolve_sub_queries(node, node);
        if (const auto join = CurrentAccess::get().cast<const Join>(node); join && join->children_resolved() && join->duplicate_resolved()) {
            return resolve_sub_queries(node, node);
        }
        if (CurrentAccess::get().cast<const UnresolvedTableValuedFunction>(node)) return resolve_sub_queries(node, node);
        if (dynamic_cast<const SupportsSubquery *>(&*node) && node->children_resolved()) return resolve_sub_queries(node, node);
        return {};
    });
}
} // namespace lemo::catalyst
