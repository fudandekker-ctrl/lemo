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
#include "cspark/catalyst/optimizer/rewrite_lateral_subquery.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr RewriteLateralSubquery::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null lateral rewrite plan");
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::LATERAL_JOIN); }, unknown_rule_id,
        [&](const Ptr &p) -> std::optional<Ptr> {
            const auto join = CurrentAccess::get().cast<const LateralJoin>(p);
            if (!join) return {};
            const auto subquery = join->right();
            auto right = DecorrelateInnerQuery::rewrite_domain_joins(join->left(),subquery->plan(),subquery->join_cond(),options_value());
            auto conditions = subquery->join_cond();
            if (join->condition()) conditions.insert(conditions.begin(),*join->condition());
            std::optional<Expression::Ptr> condition;
            for (const auto &e : conditions) condition = condition ? Expression::Ptr([&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, *condition,e); }()) : e;
            JoinHint hint;
            if (subquery->hint()) hint.right_hint = *subquery->hint();
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, join->left(),right,join->join_type(),condition,hint); }();
        });
}
} // namespace cspark::catalyst
