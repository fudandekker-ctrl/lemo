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
        const auto j=std::dynamic_pointer_cast<const AsOfJoin>(p);if(!j)return {};
        if(!j->resolved())throw std::invalid_argument("RewriteAsOfJoin requires native-bound analyzed inputs and tolerance assertion");
        const auto outer=[&](const Expression::Ptr &expression) {
            return expression->transform_up([&](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
                const auto a=std::dynamic_pointer_cast<const AttributeReference>(e);
                if(a && j->left()->output_set().contains(*a))return std::make_shared<OuterReference>(a);
                return {};
            });
        };
        Expression::Ptr condition=j->condition() ? Expression::Ptr(std::make_shared<And>(*j->condition(),j->as_of_condition())) : j->as_of_condition();
        auto filtered=std::make_shared<Filter>(outer(condition),j->right());
        auto nearest=backend_->min_by(backend_->create_struct(j->right()->output()),outer(j->order_expression()));
        if(!nearest)throw std::logic_error("AsOfJoin backend returned null MinBy");
        auto agg_expr=std::make_shared<Alias>(nearest->to_aggregate_expression(),"__nearest_right__");
        auto aggregate=std::make_shared<Aggregate>(Expression::Children{},Aggregate::AggregateList{agg_expr},filtered);
        auto output=j->left()->output();Project::ProjectList list(output.begin(),output.end());
        list.push_back(std::make_shared<Alias>(std::make_shared<ScalarSubquery>(aggregate,Expression::Children(output.begin(),output.end())),"__right__"));
        auto projected=std::make_shared<Project>(std::move(list),j->left());
        Ptr filter_right=projected;
        if(!dynamic_cast<const LeftOuter *>(j->join_type().get()))filter_right=std::make_shared<Filter>(std::make_shared<IsNotNull>(projected->output().back()),projected);
        Project::ProjectList fields(output.begin(),output.end());const auto right=j->right()->output();
        for(size_t i=0;i<right.size();++i)fields.push_back(std::make_shared<Alias>(std::make_shared<GetStructField>(filter_right->output().back(),static_cast<int32_t>(i)),right[i]->name()));
        auto result=std::make_shared<Project>(std::move(fields),filter_right);
        const auto old=j->output(),next=result->output();LogicalPlan::AttrMapping mapping;
        for(size_t i=0;i<old.size();++i)mapping.emplace_back(old[i],next[i]);
        return std::make_pair(result,std::move(mapping));
    });
}
} // namespace cspark::catalyst
