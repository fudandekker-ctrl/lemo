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
#include "cspark/catalyst/optimizer/pullup_correlated_predicates.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp"
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/list_query.hpp"
#include "cspark/catalyst/plans/logical/supports_subquery.hpp"
namespace cspark::catalyst {
namespace {
using Plan=LogicalPlan::Ptr;using Expr=Expression::Ptr;using Exprs=Expression::Children;
std::optional<Expr> conjunction(const Exprs &expressions) {
    std::optional<Expr> result;
    for(const auto &e:expressions)result=result?Expr(std::make_shared<And>(*result,e)):e;
    return result;
}
bool may_have_count_bug(const Aggregate &aggregate) {
    return aggregate.grouping_expressions().empty() && std::any_of(aggregate.aggregate_expressions().begin(),aggregate.aggregate_expressions().end(),[](const auto &e) {
        return e->exists([](const Expr &node){const auto call=std::dynamic_pointer_cast<const AggregateExpression>(node);return call && bool(call->aggregate_function()->default_result());});
    });
}
}
std::pair<LogicalPlan::Ptr,Expression::Children> PullupCorrelatedPredicates::pull_out_correlated_predicates(const Ptr &sub,const Ptr &outer) {
    // Source mutable.Map[LogicalPlan,...] keys are structural, not plan pointers.
    std::vector<std::pair<Ptr,Exprs>> predicates;
    const auto put=[&](const Ptr &plan,Exprs expressions) {
        auto found=std::find_if(predicates.begin(),predicates.end(),[&](const auto &entry){return entry.first->fast_equals(*plan);});
        if(found==predicates.end())predicates.emplace_back(plan,std::move(expressions));else found->second=std::move(expressions);
    };
    const auto missing=[&](const Ptr &plan) {
        AttributeSet references;
        plan->foreach([&](const Ptr &p){for(const auto &entry:predicates)if(entry.first->fast_equals(*p))references=references.united(AttributeSet::from_expressions(entry.second));});
        return references.difference(plan->output_set());
    };
    auto transformed=[&] { auto access = CurrentAccess::get(); return NodeFactory<BooleanSimplification>::make(access); }()->apply(sub)->transform_up([&](const Ptr &p)->std::optional<Ptr> {
        if(const auto filter=std::dynamic_pointer_cast<const Filter>(p)) {
            Exprs correlated,local;
            for(const auto &e:PredicateHelper::split_conjunctive_predicates(filter->condition()))(SubExprUtils::contains_outer(*e)?correlated:local).push_back(e);
            if(correlated.empty())return {};
            Ptr result=filter->child();if(const auto condition=conjunction(local))result=std::make_shared<Filter>(*condition,result);
            put(result,std::move(correlated));return result;
        }
        if(const auto project=std::dynamic_pointer_cast<const Project>(p)) {
            const auto extra=missing(p).to_seq();if(extra.empty())return {};
            auto output=project->project_list();output.insert(output.end(),extra.begin(),extra.end());return std::make_shared<Project>(output,project->child());
        }
        if(const auto aggregate=std::dynamic_pointer_cast<const Aggregate>(p)) {
            const auto extra=missing(p).to_seq();if(extra.empty())return {};
            auto grouping=aggregate->grouping_expressions();auto output=aggregate->aggregate_expressions();
            grouping.insert(grouping.end(),extra.begin(),extra.end());output.insert(output.end(),extra.begin(),extra.end());
            // Source constructs a new Aggregate here, adopting its default hint.
            return std::make_shared<Aggregate>(grouping,output,aggregate->child());
        }
        if(const auto global=std::dynamic_pointer_cast<const GlobalLimit>(p);global&&Limit::unapply(*global)&&!predicates.empty())
            throw std::invalid_argument("UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED: legacy correlated LIMIT");
        return {};
    });
    Exprs conditions;for(const auto &entry:predicates)conditions.insert(conditions.end(),entry.second.begin(),entry.second.end());
    if(!outer->input_set().empty()) {
        auto result=DecorrelateInnerQuery::deduplicate(transformed,conditions,outer->input_set());
        return {result.first,SubExprUtils::strip_outer_references(result.second)};
    }
    return {transformed,SubExprUtils::strip_outer_references(conditions)};
}
bool PullupCorrelatedPredicates::guaranteed_to_return_one_row(const Ptr &query) {
    const auto rows=query->max_rows();if(rows&&*rows<=1)return true;
    std::shared_ptr<const Aggregate> aggregate=std::dynamic_pointer_cast<const Aggregate>(query);
    if(const auto filter=std::dynamic_pointer_cast<const Filter>(query))aggregate=std::dynamic_pointer_cast<const Aggregate>(filter->child());
    else if(const auto global=std::dynamic_pointer_cast<const GlobalLimit>(query)) {
        if(const auto limit=Limit::unapply(*global))aggregate=std::dynamic_pointer_cast<const Aggregate>(limit->second);
    }else if(const auto project=std::dynamic_pointer_cast<const Project>(query))aggregate=std::dynamic_pointer_cast<const Aggregate>(project->child());
    if(!aggregate)return false;
    const auto &expressions=aggregate->expressions();
    if(!std::any_of(expressions.begin(),expressions.end(),[](const Expr &e){return AggregateExpression::contains_aggregate(*e);}))return false;
    return SubExprUtils::non_equivalent_groupby_cols(*query,*aggregate).empty();
}
LogicalPlan::Ptr PullupCorrelatedPredicates::rewrite_subqueries(const Ptr &plan) const {
    const auto decorrelate=[&](const Ptr &sub,bool count_bug) {
        return options_.decorrelate_inner_query_enabled?DecorrelateInnerQuery::apply(sub,plan,services_,count_bug):pull_out_correlated_predicates(sub,plan);
    };
    return plan->transform_expressions_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::PLAN_EXPRESSION);},unknown_rule_id,
        [&](const Expr &e)->std::optional<Expr> {
            if(const auto scalar=std::dynamic_pointer_cast<const ScalarSubquery>(e);scalar&&!scalar->outer_attrs().empty()) {
                bool no_lower_count_bug=false;
                if(const auto aggregate=std::dynamic_pointer_cast<const Aggregate>(scalar->plan()))no_lower_count_bug=!aggregate->child()->exists([](const Ptr&p){const auto a=std::dynamic_pointer_cast<const Aggregate>(p);return a&&may_have_count_bug(*a);});
                const bool handled=options_.decorrelate_inner_query_enabled&&!options_.legacy_scalar_subquery_count_bug_handling&&!no_lower_count_bug;
                auto result=decorrelate(scalar->plan(),handled);
                bool count_bug;
                if(scalar->may_have_count_bug())count_bug=*scalar->may_have_count_bug();
                else if(handled)count_bug=false;
                else {const auto split=RewriteCorrelatedScalarSubquery::split_subquery(scalar->plan());count_bug=split.aggregate&&split.aggregate->grouping_expressions().empty();}
                const bool single=scalar->need_single_join()?*scalar->need_single_join():(options_.scalar_subquery_use_single_join&&!guaranteed_to_return_one_row(scalar->plan()));
                return std::make_shared<ScalarSubquery>(result.first,scalar->outer_attrs(),scalar->expr_id(),result.second.empty()?scalar->join_cond():result.second,scalar->hint(),count_bug,single);
            }
            if(const auto exists=std::dynamic_pointer_cast<const Exists>(e);exists&&!exists->outer_attrs().empty()) {
                auto result=options_.legacy_exists_in_incorrect_count_handling?pull_out_correlated_predicates(exists->plan(),plan):decorrelate(exists->plan(),true);
                return std::make_shared<Exists>(result.first,exists->outer_attrs(),exists->expr_id(),result.second.empty()?exists->join_cond():result.second,exists->hint());
            }
            if(const auto list=std::dynamic_pointer_cast<const ListQuery>(e);list&&!list->outer_attrs().empty()) {
                auto result=options_.legacy_exists_in_incorrect_count_handling?pull_out_correlated_predicates(list->plan(),plan):decorrelate(list->plan(),true);
                return std::make_shared<ListQuery>(result.first,list->outer_attrs(),list->expr_id(),list->num_cols(),result.second.empty()?list->join_cond():result.second,list->hint(),list->legacy_in_subquery_nullability());
            }
            if(const auto lateral=std::dynamic_pointer_cast<const LateralSubquery>(e);lateral&&!lateral->outer_attrs().empty()) {
                auto result=decorrelate(lateral->plan(),true);
                return std::make_shared<LateralSubquery>(result.first,lateral->outer_attrs(),lateral->expr_id(),result.second.empty()?lateral->join_cond():result.second,lateral->hint());
            }
            return {};
        });
}
LogicalPlan::Ptr PullupCorrelatedPredicates::apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null correlated predicate pullup plan");
    return plan->transform_up_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::PLAN_EXPRESSION);},unknown_rule_id,
        [&](const Ptr &p)->std::optional<Ptr> {
            if(const auto lateral=std::dynamic_pointer_cast<const LateralJoin>(p)) {
                auto result=rewrite_subqueries(p);
                if(!lateral->same_output(*result)){const auto output=lateral->output();return std::make_shared<Project>(Project::ProjectList(output.begin(),output.end()),result);}
                return result;
            }
            if(std::dynamic_pointer_cast<const Join>(p))return options_.decorrelate_predicate_subqueries_in_join_condition?std::optional<Ptr>(rewrite_subqueries(p)):std::nullopt;
            if(std::dynamic_pointer_cast<const UnaryNode>(p)||dynamic_cast<const SupportsSubquery*>(p.get()))return rewrite_subqueries(p);
            return {};
        });
}
} // namespace cspark::catalyst
