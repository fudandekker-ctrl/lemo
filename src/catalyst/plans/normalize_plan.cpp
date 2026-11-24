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
#include "cspark/catalyst/plans/normalize_plan.hpp"
#include "cspark/catalyst/optimizer/replace_expressions.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/v2_commands.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/lateral_subquery.hpp"
#include "cspark/catalyst/expressions/list_query.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/lambda_function.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/random_expressions.hpp"
#include "cspark/catalyst/expressions/with.hpp"
namespace cspark::catalyst {
namespace {
using Expr = Expression::Ptr;
AttributePtr normalized_attribute(const AttributeReference &a) {
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<AttributeReference>::make(planning_access,a.name(),a.data_type(),a.nullable(),Metadata{},ExprId(0),std::vector<std::string>{},a.type_annotations()); }();
}
PlanningBorrow<const Alias> normalized_alias(const Alias &a) {
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Alias>::make(planning_access,a.child(),a.name(),ExprId(0)); }();
}
Expr normalized_condition(const Expr &condition) {
    auto predicates = PredicateHelper::split_conjunctive_predicates(condition);
    // Sorting uses the host structural hash, with source stable ordering for equal hashes.
    std::stable_sort(predicates.begin(),predicates.end(),[](const Expr &a,const Expr &b) { return a->hash_code() < b->hash_code(); });
    auto result = predicates.at(0);
    for (size_t i=1;i<predicates.size();++i) result = [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<And>::make(planning_access,result,predicates[i]); }();
    return result;
}
}
NormalizePlan::Ptr NormalizePlan::apply(const Ptr &plan) {
    return normalize_plan(normalize_expr_ids(normalize_expressions(plan)));
}
NormalizePlan::Ptr NormalizePlan::normalize_runtime_replaceable(const Ptr &plan) { return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<ReplaceExpressions>::make(planning_access); }()->apply(plan); }
NormalizePlan::Ptr NormalizePlan::normalize_expressions(const Ptr &plan) {
    return normalize_runtime_replaceable(plan)->transform_all_expressions([](const Expr &e) -> std::optional<Expr> {
        if (const auto definition = CurrentAccess::get().cast<const CommonExpressionDef>(e))
            return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<CommonExpressionDef>::make(planning_access,definition->child(), CommonExpressionId(0)); }();
        if (const auto reference = CurrentAccess::get().cast<const CommonExpressionRef>(e))
            return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<CommonExpressionRef>::make(planning_access,CommonExpressionId(0), reference->data_type(), reference->nullable(), reference->type_annotations()); }();
        if (const auto *random=dynamic_cast<const ExpressionWithRandomSeed *>(&*e)) return random->with_new_seed(0);
        return {};
    });
}
NormalizePlan::Ptr NormalizePlan::normalize_expr_ids(const Ptr &plan) {
    if (!plan) throw std::invalid_argument("null NormalizePlan plan");
    return plan->transform_all_expressions([](const Expr &e) -> std::optional<Expr> {
        if (const auto s = CurrentAccess::get().cast<const ScalarSubquery>(e))
            return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<ScalarSubquery>::make(planning_access,normalize_expr_ids(s->plan()),s->outer_attrs(),ExprId(0),s->join_cond(),s->owned_hint(),s->may_have_count_bug(),s->need_single_join()); }();
        if (const auto s = CurrentAccess::get().cast<const LateralSubquery>(e))
            return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<LateralSubquery>::make(planning_access,normalize_expr_ids(s->plan()),s->outer_attrs(),ExprId(0),s->join_cond(),s->owned_hint()); }();
        if (const auto s = CurrentAccess::get().cast<const Exists>(e))
            return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Exists>::make(planning_access,normalize_expr_ids(s->plan()),s->outer_attrs(),ExprId(0),s->join_cond(),s->owned_hint()); }();
        if (const auto s = CurrentAccess::get().cast<const ListQuery>(e))
            return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<ListQuery>::make(planning_access,normalize_expr_ids(s->plan()),s->outer_attrs(),ExprId(0),s->num_cols(),s->join_cond(),s->owned_hint(),s->legacy_in_subquery_nullability()); }();
        if (const auto a = CurrentAccess::get().cast<const AttributeReference>(e)) return normalized_attribute(*a);
        if (const auto a = CurrentAccess::get().cast<const Alias>(e)) return normalized_alias(*a);
        if (const auto outer = CurrentAccess::get().cast<const OuterReference>(e)) {
            if (const auto a=CurrentAccess::get().cast<const AttributeReference>(outer->expression())) return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<OuterReference>::make(planning_access,normalized_attribute(*a)); }();
            if (const auto a=CurrentAccess::get().cast<const Alias>(outer->expression())) return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<OuterReference>::make(planning_access,normalized_alias(*a)); }();
        }
        if (const auto a = CurrentAccess::get().cast<const AggregateExpression>(e))
            return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<AggregateExpression>::make(planning_access,a->aggregate_function(),a->mode(),a->is_distinct(),a->filter(),ExprId(0)); }();
        if (const auto v = CurrentAccess::get().cast<const NamedLambdaVariable>(e))
            return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<NamedLambdaVariable>::make(planning_access,v->name(),v->data_type(),v->nullable(),ExprId(0),NamedLambdaVariable::Identity{},v->type_annotations()); }();
        return {};
    });
}
Expression::Ptr NormalizePlan::rewrite_binary_comparison(const Expr &condition) {
    if (const auto c = CurrentAccess::get().cast<const EqualTo>(condition)) {
        if (c->left()->hash_code()>c->right()->hash_code()) return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<EqualTo>::make(planning_access,c->right(),c->left()); }();
        return condition;
    }
    if (const auto c = CurrentAccess::get().cast<const EqualNullSafe>(condition)) {
        if (c->left()->hash_code()>c->right()->hash_code()) return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<EqualNullSafe>::make(planning_access,c->right(),c->left()); }();
        return condition;
    }
    if (const auto c = CurrentAccess::get().cast<const GreaterThan>(condition); c && c->left()->hash_code()>c->right()->hash_code()) return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<LessThan>::make(planning_access,c->right(),c->left()); }();
    if (const auto c = CurrentAccess::get().cast<const LessThan>(condition); c && c->left()->hash_code()>c->right()->hash_code()) return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<GreaterThan>::make(planning_access,c->right(),c->left()); }();
    if (const auto c = CurrentAccess::get().cast<const GreaterThanOrEqual>(condition); c && c->left()->hash_code()>c->right()->hash_code()) return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<LessThanOrEqual>::make(planning_access,c->right(),c->left()); }();
    if (const auto c = CurrentAccess::get().cast<const LessThanOrEqual>(condition); c && c->left()->hash_code()>c->right()->hash_code()) return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<GreaterThanOrEqual>::make(planning_access,c->right(),c->left()); }();
    return condition;
}
NormalizePlan::Ptr NormalizePlan::normalize_plan(const Ptr &plan) {
    if (!plan) throw std::invalid_argument("null NormalizePlan plan");
    CteIdNormalizer cte_ids;
    const auto condition = [](const Expr &e) {
        const auto predicates = PredicateHelper::split_conjunctive_predicates(e);
        Expression::Children rewritten;
        for (const auto &predicate : predicates) rewritten.push_back(rewrite_binary_comparison(predicate));
        Expr combined = rewritten.at(0);
        for (size_t i=1;i<rewritten.size();++i) combined = [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<And>::make(planning_access,combined,rewritten[i]); }();
        return normalized_condition(combined);
    };
    return plan->transform([&](const Ptr &p) -> std::optional<Ptr> {
        if (const auto f = CurrentAccess::get().cast<const Filter>(p)) return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Filter>::make(planning_access,condition(f->condition()),f->child(),f->projection_options()); }();
        if (const auto s = CurrentAccess::get().cast<const Sample>(p)) return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Sample>::make(planning_access,s->lower_bound(),s->upper_bound(),s->with_replacement(),0,s->child()); }();
        if (const auto j = CurrentAccess::get().cast<const Join>(p); j && j->condition()) {
            auto type = j->join_type();
            if (const auto existence = CurrentAccess::get().cast<const ExistenceJoin>(type)) {
                const auto attribute=CurrentAccess::get().cast<const AttributeReference>(existence->exists());
                if (!attribute) throw UnsupportedPlanNormalization("ExistenceJoin requires AttributeReference");
                type = [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<ExistenceJoin>::make(planning_access,normalized_attribute(*attribute)); }();
            }
            return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Join>::make(planning_access,j->left(),j->right(),type,condition(*j->condition()),j->hint()); }();
        }
        if (const auto local = CurrentAccess::get().cast<const LocalRelation>(p); local && local->data() && local->data()->row_count()!=0)
            throw UnsupportedPlanNormalization("nonempty LocalRelation native comparable data projection");
        if (const auto *command=dynamic_cast<const KeepAnalyzedQuery *>(&*p);
            command && CurrentAccess::get().cast<const Command>(p)) return command->store_analyzed_query();
        if (auto d = CurrentAccess::get().cast<const CTERelationDef>(p)) return cte_ids.normalize_def(d);
        if (auto r = CurrentAccess::get().cast<const CTERelationRef>(p)) return cte_ids.normalize_ref(r);
        return {};
    });
}
PlanningBorrow<const CTERelationDef> CteIdNormalizer::normalize_def(const PlanningBorrow<const CTERelationDef> &d) {
    if (!d) throw std::invalid_argument("null CTE definition");
    const auto next = counter_;
    struct Increment { int64_t &counter; ~Increment() { ++counter; } } increment{counter_};
    mapping_.insert_or_assign(d->id(),next);
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<CTERelationDef>::make(planning_access,d->child(),next,d->original_plan_with_predicates(),d->under_subquery()); }();
}
PlanningBorrow<const CTERelationRef> CteIdNormalizer::normalize_ref(const PlanningBorrow<const CTERelationRef> &r) const {
    if (!r) throw std::invalid_argument("null CTE reference");
    const auto found = mapping_.find(r->cte_id());
    if (found==mapping_.end()) return r;
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<CTERelationRef>::make(planning_access,found->second,r->resolved(),r->output(),r->is_streaming(),r->stats_opt(),r->recursive()); }();
}
} // namespace cspark::catalyst
