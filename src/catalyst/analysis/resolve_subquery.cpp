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
#include "cspark/catalyst/analysis/resolve_subquery.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/in_subquery.hpp"
#include "cspark/catalyst/expressions/lateral_subquery.hpp"
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/supports_subquery.hpp"
#include <limits>
namespace cspark::catalyst {
ResolveSubquery::ResolveSubquery(ExecuteSameContext execute)
    : Rule("org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveSubquery"), execute_same_context_(std::move(execute)) {
    if (!execute_same_context_) throw std::invalid_argument("ResolveSubquery requires Analyzer executeSameContext");
}
std::shared_ptr<const ResolveSubquery::Subquery> ResolveSubquery::resolve_sub_query(
    const std::shared_ptr<const Subquery> &expression, const Ptr &outer, const Rebuild &rebuild) const {
    auto plan = AnalysisContext::with_outer_plan(outer, [&] { return execute_same_context_(expression->plan()); });
    if (!plan) throw std::logic_error("Analyzer executeSameContext returned null");
    if (plan->resolved()) return rebuild(plan, SubExprUtils::get_outer_references(*plan));
    const auto pending = std::dynamic_pointer_cast<const Subquery>(expression->with_new_plan(plan));
    if (!pending) throw std::logic_error("subquery withNewPlan lost subquery expression");
    return pending;
}
LogicalPlan::Ptr ResolveSubquery::resolve_sub_queries(const Ptr &plan, const Ptr &outer) const {
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::PLAN_EXPRESSION);
    }, rule_id(), [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (const auto scalar = std::dynamic_pointer_cast<const ScalarSubquery>(expression); scalar && !scalar->plan()->resolved()) {
            return resolve_sub_query(scalar, outer, [&](const Ptr &p, const Expression::Children &refs) {
                return std::make_shared<ScalarSubquery>(p, refs, scalar->expr_id());
            });
        }
        if (const auto exists = std::dynamic_pointer_cast<const Exists>(expression); exists && !exists->plan()->resolved()) {
            return resolve_sub_query(exists, outer, [&](const Ptr &p, const Expression::Children &refs) {
                return std::make_shared<Exists>(p, refs, exists->expr_id());
            });
        }
        if (const auto in = std::dynamic_pointer_cast<const InSubquery>(expression); in && !in->query()->resolved() &&
            std::all_of(in->values().begin(), in->values().end(), [](const auto &e) { return e->resolved(); })) {
            auto query = resolve_sub_query(in->query(), outer, [&](const Ptr &p, const Expression::Children &refs) {
                const auto count = p->output().size();
                if (count > size_t(std::numeric_limits<int32_t>::max())) throw std::overflow_error("ListQuery column count exceeds Int32");
                return std::make_shared<ListQuery>(p, refs, in->query()->expr_id(), int32_t(count),
                    Expression::Children{}, nullptr, in->query()->legacy_in_subquery_nullability());
            });
            const auto list = std::dynamic_pointer_cast<const ListQuery>(query);
            if (!list) throw std::logic_error("resolved ListQuery lost expression type");
            // Native comparison/row binding is re-established after child rewrite.
            return std::make_shared<InSubquery>(in->values(), list, in->legacy_in_subquery_nullability());
        }
        if (const auto lateral = std::dynamic_pointer_cast<const LateralSubquery>(expression); lateral && !lateral->plan()->resolved()) {
            return resolve_sub_query(lateral, outer, [&](const Ptr &p, const Expression::Children &refs) {
                return std::make_shared<LateralSubquery>(p, refs, lateral->expr_id());
            });
        }
        // FunctionTableSubqueryArgumentExpression is not defined yet; its branch
        // belongs here when that source node is ported, not in a generic fallback.
        return {};
    });
}
LogicalPlan::Ptr ResolveSubquery::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null subquery resolution plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::PLAN_EXPRESSION);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto lateral = std::dynamic_pointer_cast<const LateralJoin>(node); lateral && lateral->left()->resolved()) {
            return resolve_sub_queries(node, std::make_shared<Project>(Project::ProjectList{}, lateral->left()));
        }
        if (std::dynamic_pointer_cast<const UnaryNode>(node) && node->children_resolved()) return resolve_sub_queries(node, node);
        if (const auto join = std::dynamic_pointer_cast<const Join>(node); join && join->children_resolved() && join->duplicate_resolved()) {
            return resolve_sub_queries(node, node);
        }
        if (std::dynamic_pointer_cast<const SupportsSubquery>(node) && node->children_resolved()) return resolve_sub_queries(node, node);
        // RelationTimeTravel / UnresolvedTableValuedFunction have no node yet.
        return {};
    });
}
} // namespace cspark::catalyst
