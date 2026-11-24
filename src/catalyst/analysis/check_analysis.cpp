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
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/optimizer/inline_cte.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
namespace cspark::catalyst {
namespace {
void assert_no_recursive_cte(const LogicalPlan::Ptr &plan) {
    plan->foreach([](const LogicalPlan::Ptr &p) {
        if (const auto ref=CurrentAccess::get().cast<const CTERelationRef>(p); ref && ref->recursive()) {
            throw AnalysisException("INVALID_RECURSIVE_REFERENCE.PLACE", "42836", {}, CurrentOrigin::get(), "Recursive CTE in subquery");
        }
        for (const auto &e:p->expressions()) if (e->tree_pattern_bits().contains_pattern(TreePattern::PLAN_EXPRESSION)) {
            e->foreach([](const Expression::Ptr &node) {
                if (const auto subquery=CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(node)) assert_no_recursive_cte(subquery->plan());
            });
        }
    });
}
}
void CheckAnalysis::check_subquery_expression(const LogicalPlan::Ptr &plan,
    const PlanningBorrow<const SubqueryExpression<LogicalPlan>> &expression) const {
    if (!plan || !expression) throw std::invalid_argument("null subquery validation input");
    if (expression->plan()->is_streaming()) throw AnalysisException("INVALID_SUBQUERY_EXPRESSION.STREAMING_QUERY", "42823", {}, plan->origin(), "Streaming query in subquery");
    assert_no_recursive_cte(expression->plan());
    check_analysis0(expression->plan());
    auto access = CurrentAccess::get();
    NodeFactory<ValidateSubqueryExpression>::make(access, subquery_settings_value())->apply(plan, expression);
}
void CheckAnalysis::check_analysis(const LogicalPlan::Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null CheckAnalysis plan");
    LogicalPlan::Ptr inlined;
    try {
        inlined = [&] { auto access = CurrentAccess::get(); return NodeFactory<InlineCTE>::make(access, true, true); }()->apply(plan);
    } catch (const AnalysisException &error) {
        throw ExtendedAnalysisException(error, plan);
    }
    {
        auto &errors = deferred_error();
        errors.clear();
        struct Clear {
            PreemptedError &error;
            ~Clear() { error.clear(); }
        } clear{errors};
        try {
            check_analysis0(inlined);
            if (const auto error = errors.get_error_opt()) { auto access = CurrentAccess::get(); PlanningFailure::rethrow(access, error); }
        } catch (const AnalysisException &error) {
            throw ExtendedAnalysisException(error, inlined);
        }
    }
    plan->set_analyzed();
}
} // namespace cspark::catalyst
