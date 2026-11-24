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
#include "cspark/catalyst/optimizer/rewrite_as_of_join.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr RewriteAsOfJoin::apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null RewriteAsOfJoin plan");
    return plan->transform_up_with_new_output([&](const Ptr &p)->std::optional<std::pair<Ptr,LogicalPlan::AttrMapping>> {
        const auto j=CurrentAccess::get().cast<const AsOfJoin>(p);if(!j)return {};
        if(!j->resolved())throw std::invalid_argument("RewriteAsOfJoin requires native-bound analyzed inputs and tolerance assertion");
        const auto outer=[&](const Expression::Ptr &expression) {
            return expression->transform_up([&](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
                const auto a=CurrentAccess::get().cast<const AttributeReference>(e);
                if(a && j->left()->output_set().contains(*a))return [&] { auto access = CurrentAccess::get(); return NodeFactory<OuterReference>::make(access, a); }();
                return {};
            });
        };
        Expression::Ptr condition=j->condition() ? Expression::Ptr([&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, *j->condition(),j->as_of_condition()); }()) : j->as_of_condition();
        auto filtered=[&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, outer(condition),j->right()); }();
        auto nearest=backend()->min_by(backend()->create_struct(j->right()->output()),outer(j->order_expression()));
        if(!nearest)throw std::logic_error("AsOfJoin backend returned null MinBy");
        auto agg_expr=[&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, nearest->to_aggregate_expression(),"__nearest_right__"); }();
        auto aggregate=[&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, Expression::Children{},Aggregate::AggregateList{agg_expr},filtered); }();
        auto output=j->left()->output();Project::ProjectList list(output.begin(),output.end());
        list.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<ScalarSubquery>::make(access, aggregate,Expression::Children(output.begin(),output.end())); }(),"__right__"); }());
        auto projected=[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(list),j->left()); }();
        Ptr filter_right=projected;
        if(!dynamic_cast<const LeftOuter *>([&] { const auto planning_checked_borrow = j->join_type(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))filter_right=[&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<IsNotNull>::make(access, projected->output().back()); }(),projected); }();
        Project::ProjectList fields(output.begin(),output.end());const auto right=j->right()->output();
        for(size_t i=0;i<right.size();++i)fields.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<GetStructField>::make(access, filter_right->output().back(),static_cast<int32_t>(i)); }(),right[i]->name()); }());
        auto result=[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(fields),filter_right); }();
        const auto old=j->output(),next=result->output();LogicalPlan::AttrMapping mapping;
        for(size_t i=0;i<old.size();++i)mapping.emplace_back(old[i],next[i]);
        return std::make_pair(result,std::move(mapping));
    });
}
} // namespace cspark::catalyst
