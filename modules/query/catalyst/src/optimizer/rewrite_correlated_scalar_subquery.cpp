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
#include "lemo/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp"
#include "lemo/catalyst/optimizer/correlated_subquery_error.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
namespace lemo::catalyst {
namespace {
using Expr = Expression::Ptr;
using Names = Project::ProjectList;
Expr typed_null(const Expr &expression) { return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(expression->data_type()),expression->type_annotations()); }(); }
std::optional<Expr> conjunction(const Expression::Children &conditions) {
    std::optional<Expr> result;
    for (const auto &condition : conditions) result=result?Expr([&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, *result,condition); }()):condition;
    return result;
}
Names named(const Expression::Children &expressions) {
    Names result;
    for (const auto &expression : expressions) {
        auto name=CurrentAccess::get().cast<const NamedExpression>(expression);
        if (!name) throw std::logic_error("scalar rewrite lost NamedExpression");
        result.push_back(std::move(name));
    }
    return result;
}
}
Expression::Ptr RewriteCorrelatedScalarSubquery::extract(const Expr &expression, Subqueries &subqueries) {
    return expression->transform_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::SCALAR_SUBQUERY);},unknown_rule_id,
        [&](const Expr &e)->std::optional<Expr> {
            const auto sub=CurrentAccess::get().cast<const ScalarSubquery>(e);
            if (!sub || sub->children().empty()) return {};
            if (sub->plan()->output().empty()) throw std::invalid_argument("scalar subquery has no value column");
            subqueries.push_back(sub);
            return sub->plan()->output()[0]->with_nullability(true);
        });
}
Expression::Ptr RewriteCorrelatedScalarSubquery::try_eval(const Expr &expression) const {
    const auto trimmed=trim_aliases(expression);
    // A prepared value is forwarded; only an expression needs evaluation.
    if (CurrentAccess::get().cast<const Literal>(trimmed)) return trimmed;
    if (!trimmed->foldable()) return expression;
    const auto result=options_value().evaluator(trimmed->fresh_copy_if_contains_stateful_expression());
    if (const auto error=result.error()) std::rethrow_exception(error);
    if (!result.value()) throw std::invalid_argument("native evaluator cannot evaluate foldable scalar empty-input expression");
    if (!result.value()->type().EqualsIncludingCollation(trimmed->data_type())) throw std::logic_error("scalar empty-input native result type mismatch");
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, *result.value(),trimmed->type_annotations()); }();
}
Expression::Ptr RewriteCorrelatedScalarSubquery::binding_expr(const Expr &expression,const AttributeMap<Expr> &bindings) const {
    auto rewritten=expression->transform([&](const Expr &e)->std::optional<Expr> {
        const auto attribute=CurrentAccess::get().cast<const AttributeReference>(e);
        if (!attribute) return {};
        if (const auto binding=bindings.get(*attribute)) return *binding;
        return typed_null(attribute);
    });
    return try_eval(rewritten);
}
std::optional<Expression::Ptr> RewriteCorrelatedScalarSubquery::eval_subquery_on_zero_tuples(const Ptr &plan) const {
    std::function<AttributeMap<Expr>(const Ptr &)> eval_plan;
    eval_plan=[&](const Ptr &p)->AttributeMap<Expr> {
        if (const auto alias=CurrentAccess::get().cast<const SubqueryAlias>(p)) return eval_plan(alias->child());
        if (const auto filter=CurrentAccess::get().cast<const Filter>(p)) {
            const auto bindings=eval_plan(filter->child());
            if (!bindings.size()) return bindings;
            const auto condition=binding_expr(filter->condition(),bindings);
            if (!condition->foldable()) {
                AttributeMap<Expr>::Entries result;
                for (const auto &entry:bindings.iterator()) result.emplace_back(entry.first,[&] { auto access = CurrentAccess::get(); return NodeFactory<If>::make(access, condition,entry.second,typed_null(entry.second)); }());
                return AttributeMap<Expr>(std::move(result));
            }
            // binding_expr has already evaluated a foldable condition.
            // Consume its value rather than compiling that Literal again.
            const auto literal=CurrentAccess::get().cast<const Literal>(condition);
            if (!literal || literal->data_type()!=duckdb::LogicalType::BOOLEAN) throw std::logic_error("scalar empty-input filter must evaluate to native BOOLEAN");
            if (literal->value().IsNull() || !literal->value().GetValue<bool>()) return {};
            return bindings;
        }
        if (const auto project=CurrentAccess::get().cast<const Project>(p)) {
            const auto bindings=eval_plan(project->child());
            if (!bindings.size()) return bindings;
            AttributeMap<Expr>::Entries result;
            for (const auto &e:project->project_list()) result.emplace_back(e->to_attribute(),binding_expr(e,bindings));
            return AttributeMap<Expr>(std::move(result));
        }
        if (const auto aggregate=CurrentAccess::get().cast<const Aggregate>(p)) return eval_aggregate_on_zero_tuples(*aggregate,options_value().evaluator);
        if (CurrentAccess::get().cast<const LeafNode>(p)) {
            AttributeMap<Expr>::Entries result;
            for (const auto &a:p->output()) result.emplace_back(a,typed_null(a));
            return AttributeMap<Expr>(std::move(result));
        }
        if (p->children().empty()) throw std::logic_error("scalar empty-input non-leaf has no children");
        AttributeMap<Expr> bindings;
        for (const auto &child:p->children()) bindings=bindings.concat(eval_plan(child));
        AttributeMap<Expr>::Entries result;
        for (const auto &a:p->output()) result.emplace_back(a,binding_expr(a,bindings));
        return AttributeMap<Expr>(std::move(result));
    };
    if (plan->output().empty()) throw std::invalid_argument("scalar subquery has no value column");
    const auto bindings=eval_plan(plan);
    const auto result=bindings.get(*plan->output()[0]);
    if (!result) return {};
    if (const auto literal=CurrentAccess::get().cast<const Literal>(*result);literal&&literal->value().IsNull()) return {};
    return result;
}
std::pair<LogicalPlan::Ptr,AttributeMap<AttributePtr>> RewriteCorrelatedScalarSubquery::construct_left_joins(const Ptr &child,const Subqueries &subqueries) const {
    AttributeMap<AttributePtr>::Entries mapping;
    auto current=child;
    for (const auto &sub:subqueries) {
        auto query=DecorrelateInnerQuery::rewrite_domain_joins(current,sub->plan(),sub->join_cond(),options_value().domain);
        if (query->output().empty()) throw std::invalid_argument("scalar subquery has no value column");
        const auto original=query->output()[0];
        JoinHint hint;
        if (sub->hint()) hint.right_hint=*sub->hint();
        const auto zero=eval_subquery_on_zero_tuples(query);
        JoinType::Ptr type=sub->need_single_join()==std::optional<bool>(true)?JoinType::Ptr([&] { auto access = CurrentAccess::get(); return NodeFactory<LeftSingle>::make(access); }()):JoinType::Ptr([&] { auto access = CurrentAccess::get(); return NodeFactory<LeftOuter>::make(access); }());
        const auto ordinary=[&]()->Ptr {
            const auto output=current->output();Names fields(output.begin(),output.end());fields.push_back(original->with_nullability(true));
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, fields,[&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, current,query,type,conjunction(sub->join_cond()),hint); }()); }();
        };
        if (options_value().testing&&!sub->may_have_count_bug()) throw std::logic_error("scalar rewrite requires Pullup mayHaveCountBug annotation");
        const auto output=current->output();
        if (!options_value().legacy_duplicate_between_input && std::any_of(output.begin(),output.end(),[&](const auto &a){return a->fast_equals(*original);})) continue;
        if (!zero || (!sub->may_have_count_bug().value_or(true)&&!options_value().legacy_incorrect_count_handling)) { current=ordinary();continue; }
        const auto split=split_subquery(query);
        if (!split.aggregate) { current=ordinary();continue; }
        auto marker=[&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, Literal::true_literal(),"alwaysTrue"); }();
        auto marker_ref=marker->to_attribute()->with_nullability(true);
        PlanningBorrow<const Alias> result;
        Ptr right;
        if (!split.having) {
            result=[&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<If>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<IsNull>::make(access, marker_ref); }(),*zero,original); }(),original->name()); }();
            const auto values=query->output();Names fields(values.begin(),values.end());fields.push_back(marker);
            right=[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, fields,query); }();
        } else {
            Ptr root=split.aggregate;
            const auto inputs=split.aggregate->output();
            for (auto it=split.top_part.rbegin();it!=split.top_part.rend();++it) {
                if (const auto project=CurrentAccess::get().cast<const Project>(*it)) {
                    auto fields=project->project_list().to_vector();fields.insert(fields.end(),inputs.begin(),inputs.end());root=[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, fields,root); }();
                } else if (const auto alias=CurrentAccess::get().cast<const SubqueryAlias>(*it)) root=alias->with_new_children({root});
                else throw CorrelatedSubqueryOperatorError((*it)->tree_string());
            }
            auto expression=[&] { auto access = CurrentAccess::get(); return NodeFactory<CaseWhen>::make(access, CaseWhen::Branches{{[&] { auto access = CurrentAccess::get(); return NodeFactory<IsNull>::make(access, marker_ref); }(),*zero},
                {[&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, split.having->condition()); }(),typed_null(original)}},original); }();
            result=[&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, expression,original->name()); }();
            const auto values=root->output();Names fields(values.begin(),values.end());fields.push_back(marker);
            right=[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, fields,root); }();
        }
        // The correction is evaluated above the left join, where all build-side
        // attributes, including HAVING inputs, can be NULL on an unmatched row.
        AttributeMap<AttributePtr>::Entries nullable_build;
        for(const auto &attribute:right->output())
            if(!attribute->nullable())nullable_build.emplace_back(attribute,attribute->with_nullability(true));
        result=CurrentAccess::get().cast<const Alias>(update_attrs(result,AttributeMap<AttributePtr>(std::move(nullable_build))));
        if(!result)throw std::logic_error("scalar subquery correction lost its result alias");
        mapping.emplace_back(original,result->to_attribute());
        Names fields(output.begin(),output.end());fields.push_back(result);
        current=[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, fields,[&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, current,right,type,conjunction(sub->join_cond()),hint); }()); }();
    }
    return {current,AttributeMap<AttributePtr>(std::move(mapping))};
}
Expression::Ptr RewriteCorrelatedScalarSubquery::update_attrs(const Expr &expression,const AttributeMap<AttributePtr> &mapping) {
    if (!mapping.size()) return expression;
    return expression->transform([&](const Expr &e)->std::optional<Expr> {
        if (const auto a=CurrentAccess::get().cast<const AttributeReference>(e)) if (const auto result=mapping.get(*a)) return *result;
        return {};
    });
}
LogicalPlan::Ptr RewriteCorrelatedScalarSubquery::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null scalar subquery rewrite plan");
    return plan->transform_up_with_new_output([&](const Ptr &p)->std::optional<std::pair<Ptr,LogicalPlan::AttrMapping>> {
        Subqueries subqueries;
        Ptr result;
        if (const auto aggregate=CurrentAccess::get().cast<const Aggregate>(p)) {
            Expression::Children expressions;
            for (const auto &e:aggregate->aggregate_expressions()) expressions.push_back(extract(e,subqueries));
            if (subqueries.empty()) return {};
            auto grouping=aggregate->grouping_expressions();
            for (auto &e:grouping) for (const auto &sub:subqueries) if (sub->semantic_equals(*e)) {e=sub->plan()->output()[0];break;}
            const auto joined=construct_left_joins(aggregate->child(),subqueries);
            for (auto &e:expressions) e=update_attrs(e,joined.second);
            auto next=[&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, grouping,named(expressions),joined.first); }();
            const auto correlated=[](const Expr&e){return ScalarSubquery::has_correlated_scalar_subquery(*e);};
            if ([&] { const auto planning_range_0 = next->grouping_expressions(); return std::any_of(planning_range_0.begin(),planning_range_0.end(),correlated); }() &&
                ![&] { const auto planning_range_0 = next->aggregate_expressions(); return std::any_of(planning_range_0.begin(),planning_range_0.end(),correlated); }())
                throw CatalystInternalError("Fail to rewrite correlated scalar subqueries in Aggregate:\n" + next->tree_string(), CurrentOrigin::get());
            result=next;
        } else if (const auto project=CurrentAccess::get().cast<const Project>(p)) {
            Expression::Children expressions;
            for (const auto &e:project->project_list()) expressions.push_back(extract(e,subqueries));
            if (subqueries.empty()) return {};
            const auto joined=construct_left_joins(project->child(),subqueries);
            for (auto &e:expressions) e=update_attrs(e,joined.second);
            result=[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, named(expressions),joined.first); }();
        } else if (const auto filter=CurrentAccess::get().cast<const Filter>(p)) {
            auto condition=extract(filter->condition(),subqueries);
            if (subqueries.empty()) return {};
            const auto joined=construct_left_joins(filter->child(),subqueries);
            const auto output=filter->output();
            result=[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Names(output.begin(),output.end()),[&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, update_attrs(condition,joined.second),joined.first); }()); }();
        } else return {};
        const auto old=p->output(),next=result->output();
        if (old.size()!=next.size()) throw std::logic_error("scalar rewrite changed public output width");
        LogicalPlan::AttrMapping mapping;
        for (size_t i=0;i<old.size();++i) mapping.emplace_back(old[i],next[i]);
        return std::make_pair(result,std::move(mapping));
    });
}
} // namespace lemo::catalyst
