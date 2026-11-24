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
#include "cspark/catalyst/optimizer/simplify_case_conversion_expressions.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr SimplifyCaseConversionExpressions::apply(const Ptr &plan)const{
    if(!plan)throw std::invalid_argument("null SimplifyCaseConversionExpressions plan");
    const auto relevant=[](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::UPPER_OR_LOWER);};
    return plan->transform_with_pruning(relevant,rule_id(),[&](const Ptr &node)->std::optional<Ptr>{
        return node->transform_expressions_up_with_pruning(relevant,rule_id(),[&](const Expression::Ptr &expression)->std::optional<Expression::Ptr>{
            if(!dynamic_cast<const Upper *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())&&!dynamic_cast<const Lower *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))return {};
            const auto *outer=static_cast<const CaseConversionExpression *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
            if(!dynamic_cast<const Upper *>([&] { const auto planning_checked_borrow = outer->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())&&!dynamic_cast<const Lower *>([&] { const auto planning_checked_borrow = outer->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))return {};
            const auto *inner=static_cast<const CaseConversionExpression *>([&] { const auto planning_checked_borrow = outer->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
            if(!outer->binding_matches_input()||!inner->binding_matches_input())return {};
            if(!qualification())throw std::logic_error("Case conversion native qualification service is not configured");
            if(!qualification()(*outer,*inner))return {};
            auto result=CurrentAccess::get().cast<const CaseConversionExpression>(outer->with_new_children({inner->child()}));
            if(!result->binding_matches_input())throw std::logic_error("Case conversion qualification violated native input binding");
            return result;
        });
    });
}
} // namespace cspark::catalyst
