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
PlanningBorrow<const Sort> rebuild_sort(const PlanningBorrow<const Sort> &sort,const Expression::Children &keys,LogicalPlan::Ptr child) {
    if(keys.size()!=sort->order().size())throw std::logic_error("aggregate sort key arity changed");
    SortOrder::Ordering orders;
    for(size_t i=0;i<keys.size();++i) {
        auto old_children=sort->order()[i]->children();Expression::Children children(old_children.begin(),old_children.end());children[0]=keys[i];
        auto order=CurrentAccess::get().cast<const SortOrder>(sort->order()[i]->with_new_children(std::move(children)));
        if(!order)throw std::logic_error("aggregate sort copy lost SortOrder");
        orders.push_back(std::move(order));
    }
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Sort>::make(planning_access, std::move(orders),sort->global(),std::move(child),sort->hint()); }();
}
}
ResolveAggregateFunctions::GCArgs ResolveAggregateFunctions::prepare(PlanningOwnerAccess &access,PlanningBorrow<const CollationRulesRunner> collation,bool run_collation) {
    std::string name="org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveAggregateFunctions";
    if(run_collation && !collation)throw std::invalid_argument("ResolveAggregateFunctions requires native collation rules when enabled");
    return {std::move(name),{access.member(collation),run_collation}};
}
LogicalPlan::Ptr ResolveAggregateFunctions::apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null aggregate resolution plan");
    return do_apply(fields_.get<1>()?collation()->apply(plan):plan);
}
LogicalPlan::Ptr ResolveAggregateFunctions::do_apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null aggregate resolution plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::AGGREGATE);},rule_id(),
        [&](const Ptr &node)->std::optional<Ptr> {
            if(const auto having=CurrentAccess::get().cast<const UnresolvedHaving>(node)) {
                const auto agg=CurrentAccess::get().cast<const Aggregate>(having->child());
                if(agg && agg->resolved() && having->having_condition()->resolved())
                    return resolve_operator_with_aggregate({having->having_condition()},agg,[](const Expressions &exprs,const auto &child)->Ptr {
                        if(exprs[0]->resolved())return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Filter>::make(planning_access, exprs[0],child); }();
                        return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<UnresolvedHaving>::make(planning_access, exprs[0],child); }();
                    });
            }
            if(const auto filter=CurrentAccess::get().cast<const Filter>(node)) {
                const auto agg=CurrentAccess::get().cast<const Aggregate>(filter->child());
                if(agg && agg->resolved() && filter->condition()->resolved())
                    return resolve_operator_with_aggregate({filter->condition()},agg,[](const Expressions &exprs,const auto &child)->Ptr {return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Filter>::make(planning_access, exprs[0],child); }();});
            }
            const auto sort=CurrentAccess::get().cast<const Sort>(node);
            const auto sort_order=sort?sort->order():SortOrder::Ordering{};
            if(sort && std::all_of(sort_order.begin(),sort_order.end(),[](const auto &order){return order->resolved();})) {
                const auto filter=CurrentAccess::get().cast<const Filter>(sort->child());
                const auto agg=CurrentAccess::get().cast<const Aggregate>(filter?filter->child():sort->child());
                if(agg && agg->resolved() && (!filter || filter->condition()->resolved())) {
                    Expressions keys;for(const auto &order:sort->order())keys.push_back(order->child());
                    return resolve_operator_with_aggregate(keys,agg,[&](const Expressions &exprs,const auto &child)->Ptr {
                        Ptr next=filter?Ptr([&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Filter>::make(planning_access, filter->condition(),child); }()):Ptr(child);
                        return rebuild_sort(sort,exprs,std::move(next));
                    });
                }
            }
            return {};
        });
}
std::pair<ResolveAggregateFunctions::ExtraExpressions,ResolveAggregateFunctions::Expressions>
ResolveAggregateFunctions::resolve_exprs_with_aggregate(const Expressions &exprs,const PlanningBorrow<const Aggregate> &agg) const {
    if(!agg)throw std::invalid_argument("null aggregate expressions context");
    ExtraExpressions extra;Expressions resolved;
    for(const auto &e:exprs) {
        if(!e)throw std::invalid_argument("null aggregate resolution expression");
        resolved.push_back(e->resolved()?build_agg_expr_list(e,agg,extra):e);
    }
    return {std::move(extra),std::move(resolved)};
}
Expression::Ptr ResolveAggregateFunctions::build_agg_expr_list(const Expression::Ptr &e,const PlanningBorrow<const Aggregate> &agg,ExtraExpressions &extra) const {
    for(const auto &candidate:agg->aggregate_expressions()) {
        const auto alias=CurrentAccess::get().cast<const Alias>(candidate);
        if((alias?alias->child():candidate)->semantic_equals(*e))return candidate->to_attribute();
    }
    const auto add=[&](const Expression::Ptr &cleaned)->Expression::Ptr {
        auto alias=[&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Alias>::make(planning_access, cleaned,cleaned->simple_string()); }();extra.push_back(alias);return alias->to_attribute();
    };
    if(dynamic_cast<const AggregateExpression *>(&*e))return add(trim_temp_resolved_column(e));
    const auto groups=agg->grouping_expressions();
    if(std::any_of(groups.begin(),groups.end(),[&](const auto &group){return group->semantic_equals(*e);})) {
        const auto clean=trim_temp_resolved_column(e);
        if(const auto named=CurrentAccess::get().cast<const NamedExpression>(clean)){extra.push_back(named);return named->to_attribute();}
        return add(clean);
    }
    if(const auto temp=CurrentAccess::get().cast<const TempResolvedColumn>(e)) {
        const auto tried=[&]()->Expression::Ptr {return CurrentOrigin::with_origin(temp->origin(),[&]{return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<TempResolvedColumn>::make(planning_access, temp->child(),temp->name_parts(),true); }();});};
        if(dynamic_cast<const Attribute *>(&*temp->child()))return tried();
        const auto child=temp->child()->transform_up([](const Expression::Ptr &node)->std::optional<Expression::Ptr> {
            if(const auto a=CurrentAccess::get().cast<const Attribute>(node))return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<TempResolvedColumn>::make(planning_access, a,std::vector<std::string>{a->name()}); }();
            return {};
        });
        const auto resolved=build_agg_expr_list(child,agg,extra);
        return resolved->tree_pattern_bits().contains_pattern(TreePattern::TEMP_RESOLVED_COLUMN)?tried():resolved;
    }
    return e->with_new_children([&]{Expression::Children children;for(const auto &child:e->children())children.push_back(build_agg_expr_list(child,agg,extra));return children;}());
}
Expression::Ptr ResolveAggregateFunctions::trim_temp_resolved_column(const Expression::Ptr &e) {
    return e->transform([](const Expression::Ptr &node)->std::optional<Expression::Ptr> {
        if(const auto temp=CurrentAccess::get().cast<const TempResolvedColumn>(node))return temp->child();
        return {};
    });
}
LogicalPlan::Ptr ResolveAggregateFunctions::resolve_operator_with_aggregate(const Expressions &exprs,const PlanningBorrow<const Aggregate> &agg,const BuildOperator &build) const {
    if(!build)throw std::invalid_argument("null aggregate operator builder");
    auto aggregate_expressions = resolve_exprs_with_aggregate(exprs,agg);
    auto &extra = aggregate_expressions.first;
    auto &resolved = aggregate_expressions.second;
    if(extra.empty())return build(resolved,agg);
    auto output=agg->aggregate_expressions();output.insert(output.end(),extra.begin(),extra.end());
    auto child=[&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(planning_access, agg->grouping_expressions(),std::move(output),agg->child(),agg->hint()); }();
    const auto original=agg->output();
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Project>::make(planning_access, Project::ProjectList(original.begin(),original.end()),build(resolved,std::move(child))); }();
}
} // namespace cspark::catalyst
