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
#include "lemo/catalyst/optimizer/decorrelate_inner_query.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/plans/logical/domain_join.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/window_functions.hpp"
namespace lemo::catalyst {
namespace {
using Plan=LogicalPlan::Ptr;using Expr=Expression::Ptr;using Exprs=Expression::Children;
using Attrs=LogicalPlan::Attributes;using Names=Project::ProjectList;using Map=AttributeMap<AttributePtr>;
struct Result { Plan plan;Exprs conditions;Map mapping; };
Exprs concat(Exprs left,const Exprs &right){left.insert(left.end(),right.begin(),right.end());return left;}
std::optional<Expr> conjunction(const Exprs &expressions){
    if(expressions.empty())return {};
    Expr e=expressions[0];for(size_t i=1;i<expressions.size();++i)e=[&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, e,expressions[i]); }();return e;
}
AttributeSet collect_outer(const Exprs &expressions){
    AttributeSet result;
    for(const auto &e:expressions)e->foreach([&](const Expr &node){if(const auto o=CurrentAccess::get().cast<const OuterReference>(node))result=result.added(o->to_attribute());});
    return result;
}
AttributeSet collect_outer_tree(const Plan &plan){
    AttributeSet result;plan->foreach([&](const Plan &p){result=result.united(collect_outer(p->expressions().to_vector()));});return result;
}
AttributeSet keys(const Map &map){AttributeSet result;for(const auto &entry:map.iterator())result=result.added(entry.first);return result;}
Expr replace_outer(const Expr &expression,const Map &map){
    return expression->transform_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::OUTER_REFERENCE);},unknown_rule_id,
        [&](const Expr &e)->std::optional<Expr>{if(const auto o=CurrentAccess::get().cast<const OuterReference>(e)){if(const auto a=map.get(*o->to_attribute()))return *a;}return {};});
}
Exprs replace_all(const Exprs &expressions,const Map &map){Exprs result;for(const auto &e:expressions)result.push_back(replace_outer(e,map));return result;}
Names replace_named(const Names &expressions,const Map &map){
    Names result;
    for(const auto &e:expressions){
        auto next=CurrentAccess::get().cast<const NamedExpression>(replace_outer(e,map));
        if(!next)throw std::logic_error("correlation replacement lost NamedExpression");
        if(!next->to_attribute()->semantic_equals(*e->to_attribute()))next=[&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, next,e->name(),e->expr_id()); }();
        result.push_back(std::move(next));
    }return result;
}
AttributeSet missing(const Names &expressions,const Exprs &conditions){
    Attrs output;for(const auto &e:expressions)output.push_back(e->to_attribute());
    return AttributeSet::from_expressions(conditions).difference(AttributeSet::from_expressions(Exprs(output.begin(),output.end())));
}
Map equivalents(const Exprs &conditions){
    Map::Entries entries;
    for(const auto &condition:conditions)if(const auto equality=Equality::unapply(*condition)){
        const auto left_outer=CurrentAccess::get().cast<const OuterReference>(equality->first),right_outer=CurrentAccess::get().cast<const OuterReference>(equality->second);
        const auto left_attr=CurrentAccess::get().cast<const Attribute>(equality->first),right_attr=CurrentAccess::get().cast<const Attribute>(equality->second);
        if(left_outer&&right_attr)entries.emplace_back(left_outer->to_attribute(),right_attr);
        else if(left_attr&&right_outer)entries.emplace_back(right_outer->to_attribute(),left_attr);
    }return Map(std::move(entries));
}
std::pair<Exprs,Exprs> partition(const Exprs &expressions,const std::function<bool(const Expr&)> &predicate){
    std::pair<Exprs,Exprs> result;for(const auto &e:expressions)(predicate(e)?result.first:result.second).push_back(e);return result;
}
class Recursion {
public:
    Recursion(const DecorrelateInnerQueryServices &services,bool count_bug):services_(services),count_bug_(count_bug){}
    Result run(const Plan &plan,const AttributeSet &parent={},bool aggregated=false,bool under_set=false) const;
private:
    Expr bind(PlanningBorrow<const BinaryComparison> request) const {
        if(!services_.domain.bind_comparison)throw std::invalid_argument("decorrelation requires native comparison binder");
        auto result=services_.domain.bind_comparison(request);
        const auto *bound=[&] { const auto planning_checked_borrow = result; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }();const auto *expected=[&] { const auto planning_checked_borrow = request; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }();
        if(!bound || typeid(*bound)!=typeid(*expected) || !bound->binding_matches_input() || !bound->left()->fast_equals(*request->left()))
            throw std::invalid_argument("invalid native correlation comparison binding");
        if(!bound->right()->fast_equals(*request->right())) {
            const auto cast=CurrentAccess::get().cast<const Cast>(bound->right());
            if(!cast || !cast->binding_matches_input() || !cast->child()->fast_equals(*request->right()) ||
                !(cast->native_binding()->identity || cast->native_binding()->safe_numeric_widening))
                throw std::invalid_argument("native correlation binder changed comparison operands");
        }
        return result;
    }
    Result add_domain(const Plan &plan,const AttributeSet &parent) const {
        if(parent.empty())return {plan,{},Map{}};
        Map::Entries mapping;Attrs domains;Exprs conditions;
        for(const auto &attribute:parent.to_seq()){
            auto domain=attribute->new_instance()->to_attribute();domains.push_back(domain);mapping.emplace_back(attribute,domain);
            auto condition=bind([&] { auto access = CurrentAccess::get(); return NodeFactory<EqualNullSafe>::make(access, domain,[&] { auto access = CurrentAccess::get(); return NodeFactory<OuterReference>::make(access, attribute); }()); }());
            if(!condition->resolved())throw std::invalid_argument("unable to bind correlated reference domain type");
            conditions.push_back(std::move(condition));
        }
        return {[&] { auto access = CurrentAccess::get(); return NodeFactory<DomainJoin>::make(access, domains,plan); }(),std::move(conditions),Map(std::move(mapping))};
    }
    Result count_bug(const PlanningBorrow<const Aggregate>&,const Result &,const AttributeSet &) const;
    Result limit_or_offset(const Plan &,Expr limit,Expr offset,Plan child,SortOrder::Ordering order,
        const AttributeSet &parent,bool under_set,bool offset_only) const;
    const DecorrelateInnerQueryServices &services_;const bool count_bug_;
};
Result Recursion::limit_or_offset(const Plan &original,Expr limit,Expr offset,Plan child,SortOrder::Ordering order,
    const AttributeSet &parent,bool under_set,bool offset_only) const {
    // Offset recurses over the original input (including Sort), as in the source.
    auto result=run(offset_only?CurrentAccess::get().cast<const Offset>(original)->child():child,parent,true,under_set);
    Exprs partitions;
    // Parent projections can introduce additional correlated domains (for
    // example an ANY comparison's outer operand). Their rows must not share
    // the LIMIT counter. DuckDB PushDownLimit likewise partitions by every
    // correlated delimiter key, including keys demanded above the slice.
    const auto child_outer=collect_outer_tree(child).united(parent);
    for(const auto &attribute:child_outer.iterator())if(const auto mapped=result.mapping.get(*attribute))partitions.push_back(*mapped);
    if(partitions.empty()){
        if(offset_only) result.plan=[&] { auto access = CurrentAccess::get(); return NodeFactory<Offset>::make(access, offset,result.plan); }();
        else {
            if(IntegerLiteral::unapply(*offset)!=std::optional<int32_t>(0)) result.plan=[&] { auto access = CurrentAccess::get(); return NodeFactory<Offset>::make(access, offset,result.plan); }();
            result.plan=Limit::apply(limit,result.plan);
        }
        return result;
    }
    auto access = CurrentAccess::get();
    Exprs nullable_output;
    for (const auto &attribute : result.plan->output()) {
        if (attribute->nullable()) nullable_output.push_back(attribute);
    }
    const auto widened = AttributeSet::from_expressions(nullable_output);
    SortOrder::Ordering orders;
    for (const auto &sort_order : order) {
        // The COUNT correction can widen a slot without changing its ExprId.
        auto rewritten = replace_outer(sort_order, result.mapping)->transform_down(
            [&](const Expr &part) -> std::optional<Expr> {
                const auto attribute = access.cast<const AttributeReference>(part);
                if (attribute && !attribute->nullable() && widened.contains(*attribute))
                    return attribute->with_nullability(true);
                return {};
            });
        auto bound_order = access.cast<const SortOrder>(rewritten);
        if (!bound_order) throw std::logic_error("lost SortOrder");
        orders.push_back(bound_order);
    }
    if(!services_.row_number)throw std::invalid_argument("correlated Limit/Offset requires native row_number service");
    auto window_expression=services_.row_number(partitions,orders);
    if(!window_expression)throw std::invalid_argument("native row_number service returned null");
    const auto spec=window_expression->window_spec();
    const auto frame=CurrentAccess::get().cast<const SpecifiedWindowFrame>(spec->frame_specification());
    const auto same=[](const auto &left,const auto &right){return left.size()==right.size()&&std::equal(left.begin(),left.end(),right.begin(),[](const auto&a,const auto&b){return a->fast_equals(*b);});};
    const auto actual_orders=spec->order_spec().to_vector();
    const bool domain_order=orders.empty() && actual_orders.size()==1 &&
        actual_orders[0]->is_ascending() && actual_orders[0]->null_ordering().is_nulls_first() &&
        actual_orders[0]->same_order_expressions().empty() &&
        actual_orders[0]->child()->fast_equals(*partitions.front());
    const bool same_orders=domain_order || (actual_orders.size()==orders.size() &&
        std::equal(actual_orders.begin(),actual_orders.end(),orders.begin(),[&](const auto &actual,const auto &requested) {
            return actual->direction()==requested->direction() && actual->null_ordering()==requested->null_ordering() &&
                same(actual->children(),requested->children());
        }));
    if(!dynamic_cast<const WindowFunction*>([&] { const auto planning_checked_borrow = window_expression->window_function(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || !window_expression->data_type().IsIntegral() || window_expression->nullable() ||
        !same(spec->partition_spec().to_vector(),partitions) || !same_orders || !frame || !(frame->frame_type()==RowFrame) ||
        !dynamic_cast<const UnboundedPreceding*>([&] { const auto planning_checked_borrow = frame->lower(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || !dynamic_cast<const CurrentRow*>([&] { const auto planning_checked_borrow = frame->upper(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
        throw std::invalid_argument("row_number service changed required partition/order/frame contract");
    auto rn=[&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, window_expression,"rn"); }();
    auto window=[&] { auto access = CurrentAccess::get(); return NodeFactory<Window>::make(access, Names{rn},partitions,actual_orders,result.plan); }();
    Expr predicate;
    if(offset_only)predicate=bind([&] { auto access = CurrentAccess::get(); return NodeFactory<GreaterThan>::make(access, rn->to_attribute(),offset); }());
    else if(IntegerLiteral::unapply(*offset)==std::optional<int32_t>(0))predicate=bind([&] { auto access = CurrentAccess::get(); return NodeFactory<LessThanOrEqual>::make(access, rn->to_attribute(),limit); }());
    else {
        if(!services_.add_offset_limit)throw std::invalid_argument("correlated Limit with Offset requires native addition service");
        auto sum=services_.add_offset_limit(offset,limit);if(!sum)throw std::invalid_argument("native addition service returned null");
        predicate=[&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, bind([&] { auto access = CurrentAccess::get(); return NodeFactory<GreaterThan>::make(access, rn->to_attribute(),offset); }()),bind([&] { auto access = CurrentAccess::get(); return NodeFactory<LessThanOrEqual>::make(access, rn->to_attribute(),sum); }())); }();
    }
    const auto output=result.plan->output();result.plan=[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Names(output.begin(),output.end()),[&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, predicate,window); }()); }();return result;
}
Result Recursion::count_bug(const PlanningBorrow<const Aggregate> &aggregate,const Result &input,const AttributeSet &references) const {
    if(!services_.eval_aggregate_on_zero_tuples)throw std::invalid_argument("COUNT bug handling requires native empty-input aggregate service");
    const auto defaults=services_.eval_aggregate_on_zero_tuples(*aggregate);
    auto marker=[&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, Literal::true_literal(),"alwaysTrue"); }();auto marker_ref=marker->to_attribute()->with_nullability(true);
    Names expressions,projections;
    for(const auto &a:aggregate->aggregate_expressions()){
        const auto value=defaults.get(*a->to_attribute());const auto literal=value?CurrentAccess::get().cast<const Literal>(*value):nullptr;
        if(!value || (literal&&literal->value().IsNull())){expressions.push_back(a);projections.push_back(a->to_attribute()->with_nullability(true));}
        else {
            if(!CurrentAccess::get().cast<const Alias>(a))throw std::logic_error("non-null empty-input aggregate expression must be Alias");
            auto next=a->new_instance();expressions.push_back(next);
            projections.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<If>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<IsNull>::make(access, marker_ref); }(),*value,next->to_attribute()->with_nullability(true)); }(),a->name(),a->expr_id()); }());
        }
    }
    expressions.push_back(marker);
    auto agg=[&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, aggregate->grouping_expressions(),expressions,aggregate->child(),aggregate->hint()); }();
    const auto outer=collect_outer(input.conditions).to_seq();Attrs domains;Map::Entries entries;Exprs conditions;
    for(const auto &a:outer){auto d=a->new_instance()->to_attribute();domains.push_back(d);entries.emplace_back(a,d);conditions.push_back(bind([&] { auto access = CurrentAccess::get(); return NodeFactory<EqualNullSafe>::make(access, d,[&] { auto access = CurrentAccess::get(); return NodeFactory<OuterReference>::make(access, a); }()); }()));}
    const Map mapping(std::move(entries));
    auto domain=[&] { auto access = CurrentAccess::get(); return NodeFactory<DomainJoin>::make(access, domains,agg,[&] { auto access = CurrentAccess::get(); return NodeFactory<LeftOuter>::make(access); }(),conjunction(replace_all(input.conditions,mapping))); }();
    Names output;for(const auto &p:projections)if(!references.contains(*p))output.push_back(p);output.insert(output.end(),domains.begin(),domains.end());
    return {[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, output,domain); }(),conditions,mapping};
}
Result Recursion::run(const Plan &plan,const AttributeSet &parent,bool aggregated,bool under_set) const {
    if(!SubExprUtils::has_outer_references(*plan))return add_domain(plan,parent);
    if(const auto filter=CurrentAccess::get().cast<const Filter>(plan)){
        auto parts=partition(PredicateHelper::split_conjunctive_predicates(filter->condition()),[](const Expr&e){return SubExprUtils::contains_outer(*e);});
        const auto equivalence=under_set?Map{}:equivalents(parts.first);
        const auto rebuild_filter=[](const Exprs &predicates,const Plan &child)->Plan {
            const auto condition=conjunction(predicates);
            if(!condition)return child;
            auto access=CurrentAccess::get();
            Exprs nullable;
            for(const auto &attribute:child->output())if(attribute->nullable())nullable.push_back(attribute);
            const auto widened=AttributeSet::from_expressions(nullable);
            auto corrected=(*condition)->transform_down([&](const Expr &part)->std::optional<Expr> {
                const auto attribute=access.cast<const AttributeReference>(part);
                if(attribute && !attribute->nullable() && widened.contains(*attribute))
                    return attribute->with_nullability(true);
                return {};
            });
            return NodeFactory<Filter>::make(access,corrected,child);
        };
        if(aggregated||under_set){
            auto eligible=under_set?std::make_pair(Exprs{},parts.first):partition(parts.first,[&](const Expr &predicate) {
                // A pulled equality can stand for a domain key only when its
                // outer references have an actual inner-key substitution.
                // Non-injective outer expressions such as COALESCE(k, 1)
                // retain their predicate below the per-domain LIMIT/window.
                return DecorrelateInnerQuery::can_pull_up_over_agg(predicate) &&
                    (!predicate->exists([](const Expr &node){return bool(CurrentAccess::get().cast<const Attribute>(node));}) ||
                        collect_outer(Exprs{predicate}).difference(keys(equivalence)).empty());
            });
            auto result=run(filter->child(),parent.united(collect_outer(eligible.second)).difference(keys(equivalence)),aggregated,under_set);
            result.mapping=result.mapping.concat(equivalence);
            const auto predicates=concat(replace_all(eligible.second,result.mapping),parts.second);
            result.plan=rebuild_filter(predicates,result.plan);
            result.conditions=concat(result.conditions,eligible.first);return result;
        }
        auto result=run(filter->child(),parent.difference(keys(equivalence)),aggregated,under_set);result.mapping=result.mapping.concat(equivalence);
        result.plan=rebuild_filter(parts.second,result.plan);
        result.conditions=concat(result.conditions,parts.first);return result;
    }
    if(const auto project=CurrentAccess::get().cast<const Project>(plan)){
        auto result=run(project->child(),parent.united(collect_outer(Exprs(project->project_list().begin(),project->project_list().end()))),aggregated,under_set);
        auto output = replace_named(project->project_list().to_vector(), result.mapping);
        const auto extra = missing(output, result.conditions).to_seq();
        output.insert(output.end(), extra.begin(), extra.end());

        // COUNT correction and outer domains can widen an input attribute
        // without changing its ExprId. Propagate that fact before any parent
        // sees the rebuilt projection.
        Exprs nullable_attributes;
        for (const auto &attribute : result.plan->output())
            if (attribute->nullable()) nullable_attributes.push_back(attribute);
        const auto nullable_inputs = AttributeSet::from_expressions(nullable_attributes);
        for (auto &expression : output) {
            expression = CurrentAccess::get().cast<const NamedExpression>(expression->transform_down(
                [&](const Expr &part) -> std::optional<Expr> {
                    const auto attribute = CurrentAccess::get().cast<const AttributeReference>(part);
                    if (attribute && !attribute->nullable() && nullable_inputs.contains(*attribute))
                        return attribute->with_nullability(true);
                    return {};
                }));
        }
        auto access = CurrentAccess::get();
        result.plan = NodeFactory<Project>::make(access, output, result.plan);
        return result;
    }
    if(const auto offset=CurrentAccess::get().cast<const Offset>(plan)){
        Plan child=offset->child();SortOrder::Ordering order;if(const auto sort=CurrentAccess::get().cast<const Sort>(child)){child=sort->child();order=sort->order();}
        return limit_or_offset(plan,{},offset->offset_expr(),child,order,parent,under_set,true);
    }
    if(const auto global=CurrentAccess::get().cast<const GlobalLimit>(plan))if(const auto limit=Limit::unapply(*global)){
        Plan child=limit->second;SortOrder::Ordering order;Expr offset=[&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(0)); }();
        if(const auto sort=CurrentAccess::get().cast<const Sort>(child)){order=sort->order();child=sort->child();}
        else if(const auto off=CurrentAccess::get().cast<const Offset>(child)){
            offset=off->offset_expr();child=off->child();if(const auto sort=CurrentAccess::get().cast<const Sort>(child)){order=sort->order();child=sort->child();}
        }
        return limit_or_offset(plan,limit->first,offset,child,order,parent,under_set,false);
    }
    if(const auto window=CurrentAccess::get().cast<const Window>(plan)){
        const auto outer=collect_outer(window->expressions().to_vector());if(!outer.empty())throw std::invalid_argument("correlated column not allowed in window expression");
        auto result=run(window->child(),parent.united(outer),true,under_set);
        Exprs nullable;
        for(const auto &attribute:result.plan->output())if(attribute->nullable())nullable.push_back(attribute);
        const auto widened=AttributeSet::from_expressions(nullable);
        const auto correct_nullability=[&](const Expr &expression) {
            return expression->transform_down([&](const Expr &part)->std::optional<Expr> {
                const auto attribute=CurrentAccess::get().cast<const AttributeReference>(part);
                if(attribute && !attribute->nullable() && widened.contains(*attribute))
                    return attribute->with_nullability(true);
                return {};
            });
        };
        Names expressions;for(const auto &e:window->window_expressions()){auto next=CurrentAccess::get().cast<const NamedExpression>(correct_nullability(replace_outer(e,result.mapping)));if(!next)throw std::logic_error("lost window named expression");expressions.push_back(next);}
        auto partitions=replace_all(window->partition_spec(),result.mapping);
        for(auto &partition:partitions)partition=correct_nullability(partition);
        SortOrder::Ordering orders;
        for(const auto &e:window->order_spec())orders.push_back(CurrentAccess::get().cast<const SortOrder>(correct_nullability(replace_outer(e,result.mapping))));
        const auto extra=missing(expressions,result.conditions).to_seq();
        const auto available=result.plan->output_set();
        for(const auto &key:extra) {
            if(!available.contains(*key))throw std::logic_error("decorrelated Window lost its domain key");
            if(std::none_of(partitions.begin(),partitions.end(),[&](const auto &partition) {
                    return partition->semantic_equals(*key);
                }))partitions.push_back(key);
        }
        // Window already forwards its entire child output. Adding domain keys to
        // the named window results would expose the same ExprId twice.
        auto access=CurrentAccess::get();
        for(auto &named:expressions) {
            auto updated=named->transform([&](const Expr &part)->std::optional<Expr> {
                const auto call=access.cast<const WindowExpression>(part);
                if(!call)return {};
                const auto spec=call->window_spec();
                auto actual=NodeFactory<WindowSpecDefinition>::make(access,partitions,orders,
                    spec->frame_specification(),spec->native_binding());
                return call->with_new_children({call->window_function(),actual});
            });
            named=access.cast<const NamedExpression>(updated);
            if(!named)throw std::logic_error("decorrelated Window lost a named result");
        }
        result.plan=[&] { auto access = CurrentAccess::get(); return NodeFactory<Window>::make(access, expressions,partitions,orders,result.plan,window->hint()); }();return result;
    }
    if(const auto aggregate=CurrentAccess::get().cast<const Aggregate>(plan)){
        auto result=run(aggregate->child(),parent.united(collect_outer(aggregate->expressions().to_vector())),true,under_set);
        auto grouping=replace_all(aggregate->grouping_expressions(),result.mapping);auto output=replace_named(aggregate->aggregate_expressions(),result.mapping);
        const auto extra=missing(output,result.conditions);const auto attrs=extra.to_seq();grouping.insert(grouping.end(),attrs.begin(),attrs.end());output.insert(output.end(),attrs.begin(),attrs.end());
        auto next=[&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, grouping,output,result.plan,aggregate->hint()); }();
        if(aggregate->grouping_expressions().empty()&&count_bug_)return count_bug(next,result,extra);
        result.plan=next;return result;
    }
    if(const auto distinct=CurrentAccess::get().cast<const Distinct>(plan)){auto result=run(distinct->child(),parent,true,under_set);result.plan=[&] { auto access = CurrentAccess::get(); return NodeFactory<Distinct>::make(access, result.plan); }();return result;}
    if(const auto join=CurrentAccess::get().cast<const Join>(plan)){
        Exprs correlated,uncorrelated,equalities,predicates;Map equivalence;
        if(services_.decorrelate_join_predicate_enabled){
            auto parts=join->condition()?partition(PredicateHelper::split_conjunctive_predicates(*join->condition()),[](const Expr&e){return SubExprUtils::contains_outer(*e);}):std::make_pair(Exprs{},Exprs{});
            correlated=parts.first;uncorrelated=parts.second;equivalence=under_set?Map{}:equivalents(correlated);
            auto eligible=under_set?std::make_pair(Exprs{},correlated):partition(correlated,DecorrelateInnerQuery::can_pull_up_over_agg);equalities=eligible.first;predicates=eligible.second;
            if(!dynamic_cast<const Inner*>([&] { const auto planning_checked_borrow = join->join_type(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())){predicates=correlated;equalities.clear();equivalence=Map{};}
        }else{
            if(!collect_outer(join->expressions().to_vector()).empty())throw std::invalid_argument("correlated column not allowed in join with predicate decorrelation disabled");
            if(join->condition())uncorrelated.push_back(*join->condition());
        }
        const auto required=parent.united(collect_outer(join->expressions().to_vector())).united(collect_outer(predicates)).difference(keys(equivalence));
        const auto type=join->join_type();
        bool push_left=dynamic_cast<const LeftOuter*>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())||LeftSemiOrAnti::unapply(type)||dynamic_cast<const FullOuter*>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())||SubExprUtils::has_outer_references(*join->left());
        const bool push_right=dynamic_cast<const RightOuter*>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())||dynamic_cast<const FullOuter*>([&] { const auto planning_checked_borrow = type; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())||SubExprUtils::has_outer_references(*join->right());
        if(services_.decorrelate_join_predicate_enabled&&!push_left&&!push_right&&!predicates.empty())push_left=true;
        auto left=push_left?run(join->left(),required,aggregated,under_set):Result{join->left(),{},Map{}};
        auto right=push_right?run(join->right(),required,aggregated,under_set):Result{join->right(),{},Map{}};
        auto mapping=left.mapping.concat(right.mapping).concat(equivalence);
        Exprs condition=services_.decorrelate_join_predicate_enabled?replace_all(correlated,mapping):Exprs{};condition=concat(condition,uncorrelated);
        for(const auto &entry:left.mapping.iterator())if(const auto r=right.mapping.get(*entry.first))condition.push_back(bind([&] { auto access = CurrentAccess::get(); return NodeFactory<EqualNullSafe>::make(access, entry.second,*r); }()));
        return {[&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, left.plan,right.plan,type,conjunction(condition),join->hint()); }(),concat(concat(left.conditions,right.conditions),equalities),mapping};
    }
    if(dynamic_cast<const Union*>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())||dynamic_cast<const SetOperation*>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())){
        const auto collected=collect_outer_tree(plan);const auto required=parent.united(collected);LogicalPlan::Children children;std::optional<Result> first;
        for(const auto &child:plan->children()){
            auto result=run(child,required,aggregated,true);const auto attrs=child->output();Names output(attrs.begin(),attrs.end());
            const auto projections=services_.decorrelate_union_or_set_op_under_limit_enabled?required:collected;
            for(const auto &a:projections.iterator()){const auto mapped=result.mapping.get(*a);if(!mapped)throw std::logic_error("set-operation domain projection missing mapping");output.push_back(*mapped);}
            children.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, output,result.plan); }());if(!first)first=result;
        }
        if(!first)throw std::logic_error("empty correlated set operation");return {plan->with_new_children(children),first->conditions,first->mapping};
    }
    if(const auto generate=CurrentAccess::get().cast<const Generate>(plan);generate&&generate->required_child_output().empty()){
        auto result=run(generate->child(),parent.united(collect_outer(generate->expressions().to_vector())),aggregated);
        auto generator=CurrentAccess::get().cast<const Generator>(replace_outer(generate->generator(),result.mapping));if(!generator)throw std::logic_error("correlation replacement lost generator");
        result.plan=[&] { auto access = CurrentAccess::get(); return NodeFactory<Generate>::make(access, generator,generate->unrequired_child_index(),generate->outer(),generate->qualifier(),generate->generator_output(),result.plan); }();return result;
    }
    if(const auto unary=CurrentAccess::get().cast<const UnaryNode>(plan)){
        if(!collect_outer(unary->expressions().to_vector()).empty())throw std::invalid_argument("correlated column not allowed in this unary operator");
        auto result=run(unary->child(),parent,aggregated,under_set);
        Exprs nullable;
        for(const auto &attribute:result.plan->output())if(attribute->nullable())nullable.push_back(attribute);
        const auto widened=AttributeSet::from_expressions(nullable);
        result.plan=plan->with_new_children({result.plan})->map_expressions([&](const Expr &expression) {
            return expression->transform_down([&](const Expr &part)->std::optional<Expr> {
                const auto attribute=CurrentAccess::get().cast<const AttributeReference>(part);
                if(attribute && !attribute->nullable() && widened.contains(*attribute))
                    return attribute->with_nullability(true);
                return {};
            });
        });
        return result;
    }
    throw std::invalid_argument("unsupported correlated plan in DecorrelateInnerQuery: "+plan->node_name());
}
}
std::pair<LogicalPlan::Ptr,Expression::Children> DecorrelateInnerQuery::apply(const LogicalPlan::Ptr &inner,
    const LogicalPlan::Ptr &outer,const DecorrelateInnerQueryServices &services,bool handle_count_bug){
    if(!inner||!outer)throw std::invalid_argument("null decorrelation input plan");
    auto result=Recursion(services,handle_count_bug).run([&] { auto access = CurrentAccess::get(); return NodeFactory<BooleanSimplification>::make(access); }()->apply(inner));
    auto deduplicated=deduplicate(result.plan,result.conditions,outer->input_set());
    return {deduplicated.first,SubExprUtils::strip_outer_references(deduplicated.second)};
}
} // namespace lemo::catalyst
