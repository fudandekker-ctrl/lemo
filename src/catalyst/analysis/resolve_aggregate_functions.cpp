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
#include "cspark/catalyst/analysis/resolve_aggregate_functions.hpp"
#include "cspark/catalyst/analysis/temp_resolved_column.hpp"
#include "cspark/catalyst/analysis/unresolved_having.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
namespace cspark::catalyst {
namespace {
std::shared_ptr<const Sort> rebuild_sort(const std::shared_ptr<const Sort> &sort,const Expression::Children &keys,LogicalPlan::Ptr child) {
    if(keys.size()!=sort->order().size())throw std::logic_error("aggregate sort key arity changed");
    SortOrder::Ordering orders;
    for(size_t i=0;i<keys.size();++i) {
        auto children=sort->order()[i]->children();children[0]=keys[i];
        auto order=std::dynamic_pointer_cast<const SortOrder>(sort->order()[i]->with_new_children(std::move(children)));
        if(!order)throw std::logic_error("aggregate sort copy lost SortOrder");
        orders.push_back(std::move(order));
    }
    return std::make_shared<Sort>(std::move(orders),sort->global(),std::move(child),sort->hint());
}
}
ResolveAggregateFunctions::ResolveAggregateFunctions(std::shared_ptr<const CollationRulesRunner> collation,bool run_collation)
    : Rule("org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveAggregateFunctions"),collation_(std::move(collation)),run_collation_(run_collation) {
    if(run_collation_ && !collation_)throw std::invalid_argument("ResolveAggregateFunctions requires native collation rules when enabled");
}
LogicalPlan::Ptr ResolveAggregateFunctions::apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null aggregate resolution plan");
    return do_apply(run_collation_?collation_->apply(plan):plan);
}
LogicalPlan::Ptr ResolveAggregateFunctions::do_apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null aggregate resolution plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::AGGREGATE);},rule_id(),
        [&](const Ptr &node)->std::optional<Ptr> {
            if(const auto having=std::dynamic_pointer_cast<const UnresolvedHaving>(node)) {
                const auto agg=std::dynamic_pointer_cast<const Aggregate>(having->child());
                if(agg && agg->resolved() && having->having_condition()->resolved())
                    return resolve_operator_with_aggregate({having->having_condition()},agg,[](const Expressions &exprs,const auto &child)->Ptr {
                        if(exprs[0]->resolved())return std::make_shared<Filter>(exprs[0],child);
                        return std::make_shared<UnresolvedHaving>(exprs[0],child);
                    });
            }
            if(const auto filter=std::dynamic_pointer_cast<const Filter>(node)) {
                const auto agg=std::dynamic_pointer_cast<const Aggregate>(filter->child());
                if(agg && agg->resolved() && filter->condition()->resolved())
                    return resolve_operator_with_aggregate({filter->condition()},agg,[](const Expressions &exprs,const auto &child)->Ptr {return std::make_shared<Filter>(exprs[0],child);});
            }
            if(const auto sort=std::dynamic_pointer_cast<const Sort>(node);
                    sort && std::all_of(sort->order().begin(),sort->order().end(),[](const auto &order){return order->resolved();})) {
                const auto filter=std::dynamic_pointer_cast<const Filter>(sort->child());
                const auto agg=std::dynamic_pointer_cast<const Aggregate>(filter?filter->child():sort->child());
                if(agg && agg->resolved() && (!filter || filter->condition()->resolved())) {
                    Expressions keys;for(const auto &order:sort->order())keys.push_back(order->child());
                    return resolve_operator_with_aggregate(keys,agg,[&](const Expressions &exprs,const auto &child)->Ptr {
                        Ptr next=filter?Ptr(std::make_shared<Filter>(filter->condition(),child)):Ptr(child);
                        return rebuild_sort(sort,exprs,std::move(next));
                    });
                }
            }
            return {};
        });
}
std::pair<ResolveAggregateFunctions::ExtraExpressions,ResolveAggregateFunctions::Expressions>
ResolveAggregateFunctions::resolve_exprs_with_aggregate(const Expressions &exprs,const std::shared_ptr<const Aggregate> &agg) const {
    if(!agg)throw std::invalid_argument("null aggregate expressions context");
    ExtraExpressions extra;Expressions resolved;
    for(const auto &e:exprs) {
        if(!e)throw std::invalid_argument("null aggregate resolution expression");
        resolved.push_back(e->resolved()?build_agg_expr_list(e,agg,extra):e);
    }
    return {std::move(extra),std::move(resolved)};
}
Expression::Ptr ResolveAggregateFunctions::build_agg_expr_list(const Expression::Ptr &e,const std::shared_ptr<const Aggregate> &agg,ExtraExpressions &extra) const {
    for(const auto &candidate:agg->aggregate_expressions()) {
        const auto alias=std::dynamic_pointer_cast<const Alias>(candidate);
        if((alias?alias->child():candidate)->semantic_equals(*e))return candidate->to_attribute();
    }
    const auto add=[&](const Expression::Ptr &cleaned)->Expression::Ptr {
        auto alias=std::make_shared<Alias>(cleaned,cleaned->simple_string());extra.push_back(alias);return alias->to_attribute();
    };
    if(dynamic_cast<const AggregateExpression *>(e.get()))return add(trim_temp_resolved_column(e));
    if(std::any_of(agg->grouping_expressions().begin(),agg->grouping_expressions().end(),[&](const auto &group){return group->semantic_equals(*e);})) {
        const auto clean=trim_temp_resolved_column(e);
        if(const auto named=std::dynamic_pointer_cast<const NamedExpression>(clean)){extra.push_back(named);return named->to_attribute();}
        return add(clean);
    }
    if(const auto temp=std::dynamic_pointer_cast<const TempResolvedColumn>(e)) {
        const auto tried=[&]()->Expression::Ptr {return CurrentOrigin::with_origin(temp->origin(),[&]{return std::make_shared<TempResolvedColumn>(temp->child(),temp->name_parts(),true);});};
        if(dynamic_cast<const Attribute *>(temp->child().get()))return tried();
        const auto child=temp->child()->transform_up([](const Expression::Ptr &node)->std::optional<Expression::Ptr> {
            if(const auto a=std::dynamic_pointer_cast<const Attribute>(node))return std::make_shared<TempResolvedColumn>(a,std::vector<std::string>{a->name()});
            return {};
        });
        const auto resolved=build_agg_expr_list(child,agg,extra);
        return resolved->tree_pattern_bits().contains_pattern(TreePattern::TEMP_RESOLVED_COLUMN)?tried():resolved;
    }
    return e->with_new_children([&]{Expression::Children children;for(const auto &child:e->children())children.push_back(build_agg_expr_list(child,agg,extra));return children;}());
}
Expression::Ptr ResolveAggregateFunctions::trim_temp_resolved_column(const Expression::Ptr &e) {
    return e->transform([](const Expression::Ptr &node)->std::optional<Expression::Ptr> {
        if(const auto temp=std::dynamic_pointer_cast<const TempResolvedColumn>(node))return temp->child();
        return {};
    });
}
LogicalPlan::Ptr ResolveAggregateFunctions::resolve_operator_with_aggregate(const Expressions &exprs,const std::shared_ptr<const Aggregate> &agg,const BuildOperator &build) const {
    if(!build)throw std::invalid_argument("null aggregate operator builder");
    auto [extra,resolved]=resolve_exprs_with_aggregate(exprs,agg);
    if(extra.empty())return build(resolved,agg);
    auto output=agg->aggregate_expressions();output.insert(output.end(),extra.begin(),extra.end());
    auto child=std::make_shared<Aggregate>(agg->grouping_expressions(),std::move(output),agg->child(),agg->hint());
    const auto original=agg->output();
    return std::make_shared<Project>(Project::ProjectList(original.begin(),original.end()),build(resolved,std::move(child)));
}
} // namespace cspark::catalyst
