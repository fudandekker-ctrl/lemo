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
#include "cspark/catalyst/optimizer/eliminate_resolved_hint.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"
namespace cspark::catalyst {
std::optional<HintInfo>EliminateResolvedHint::merge_hints(const std::vector<HintInfo>&hints)const{
    if(hints.empty())return {};auto result=hints.front();for(size_t i=1;i<hints.size();++i)result=result.merge(hints[i],*handler());return result;
}
std::pair<LogicalPlan::Ptr,std::vector<HintInfo>>EliminateResolvedHint::extract_hints_from_plan(const Ptr&plan)const{
    if(!plan)throw std::invalid_argument("null hint extraction plan");
    if(const auto h = CurrentAccess::get().cast<const ResolvedHint>(plan)){
        auto extracted=extract_hints_from_plan(h->child());extracted.second.insert(extracted.second.begin(),h->hints());return extracted;
    }
    if(const auto u = CurrentAccess::get().cast<const UnaryNode>(plan)){
        auto extracted=extract_hints_from_plan(u->child());return {u->with_new_children({extracted.first}),std::move(extracted.second)};
    }
    if(const auto i = CurrentAccess::get().cast<const Intersect>(plan)){
        auto extracted=extract_hints_from_plan(i->left());return {i->with_new_children({extracted.first,i->right()}),std::move(extracted.second)};
    }
    if(const auto e = CurrentAccess::get().cast<const Except>(plan)){
        auto extracted=extract_hints_from_plan(e->left());return {e->with_new_children({extracted.first,e->right()}),std::move(extracted.second)};
    }
    return {plan,{}};
}
LogicalPlan::Ptr EliminateResolvedHint::pull_hints_into_subqueries(const Ptr&plan)const{
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits&bits){return bits.contains_pattern(TreePattern::PLAN_EXPRESSION);},unknown_rule_id,[&](const Expression::Ptr&e)->std::optional<Expression::Ptr>{
        const auto s = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(e);if(!s||s->hint())return {};
        auto extracted=extract_hints_from_plan(s->plan());auto hint=merge_hints(extracted.second);
        auto replacement=CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(s->with_new_plan(extracted.first));
        if(!replacement)throw std::logic_error("subquery with_new_plan changed expression family");
        return replacement->with_new_hint(hint?std::make_shared<const HintInfo>(*hint):nullptr);
    });
}
LogicalPlan::Ptr EliminateResolvedHint::apply(const Ptr&plan)const{
    if(!plan)throw std::invalid_argument("null hint elimination plan");
    auto joined=plan->transform_up([&](const Ptr&p)->std::optional<Ptr>{
        const auto j = CurrentAccess::get().cast<const Join>(p);if(!j||!j->hint().is_empty())return {};
        auto left=extract_hints_from_plan(j->left()),right=extract_hints_from_plan(j->right());
        JoinHint hint{merge_hints(left.second),merge_hints(right.second)};
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, left.first,right.first,j->join_type(),j->condition(),std::move(hint)); }();
    });
    auto pulled=pull_subqueries()?pull_hints_into_subqueries(joined):joined;
    return pulled->transform_up([&](const Ptr&p)->std::optional<Ptr>{
        if(const auto h = CurrentAccess::get().cast<const ResolvedHint>(p)){handler()->join_not_found_for_join_hint(h->hints());return h->child();}return {};
    });
}
} // namespace cspark::catalyst
