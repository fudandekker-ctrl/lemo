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
#include "cspark/catalyst/optimizer/rewrite_non_correlated_exists.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr RewriteNonCorrelatedExists::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null RewriteNonCorrelatedExists plan");
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::EXISTS_SUBQUERY);
    }, unknown_rule_id, [](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        const auto exists = CurrentAccess::get().cast<const Exists>(e);
        if (!exists || !exists->children().empty()) return {};
        const auto limit = [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(1)); }();
        const auto value = [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(1)); }();
        const auto output = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, value, "col"); }();
        const auto projected = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList{output}, exists->plan()); }();
        const auto scalar = [&] { auto access = CurrentAccess::get(); return NodeFactory<ScalarSubquery>::make(access, Limit::apply(limit, projected), Expression::Children{},
            exists->expr_id(), Expression::Children{}, exists->owned_hint()); }();
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<IsNotNull>::make(access, scalar); }();
    });
}
} // namespace cspark::catalyst
