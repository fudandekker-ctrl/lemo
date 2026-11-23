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
    return std::make_shared<AttributeReference>(a.name(),a.data_type(),a.nullable(),Metadata{},ExprId(0),std::vector<std::string>{},a.type_annotations());
}
std::shared_ptr<const Alias> normalized_alias(const Alias &a) {
    return std::make_shared<Alias>(a.child(),a.name(),ExprId(0));
}
Expr normalized_condition(const Expr &condition) {
    auto predicates = PredicateHelper::split_conjunctive_predicates(condition);
    // Sorting uses the host structural hash, with source stable ordering for equal hashes.
    std::stable_sort(predicates.begin(),predicates.end(),[](const Expr &a,const Expr &b) { return a->hash_code() < b->hash_code(); });
    auto result = predicates.at(0);
    for (size_t i=1;i<predicates.size();++i) result = std::make_shared<And>(result,predicates[i]);
    return result;
}
}
NormalizePlan::Ptr NormalizePlan::apply(const Ptr &plan) {
    return normalize_plan(normalize_expr_ids(normalize_expressions(plan)));
}
NormalizePlan::Ptr NormalizePlan::normalize_runtime_replaceable(const Ptr &plan) { return ReplaceExpressions().apply(plan); }
NormalizePlan::Ptr NormalizePlan::normalize_expressions(const Ptr &plan) {
    return normalize_runtime_replaceable(plan)->transform_all_expressions([](const Expr &e) -> std::optional<Expr> {
        if (const auto *definition = dynamic_cast<const CommonExpressionDef *>(e.get()))
            return std::make_shared<CommonExpressionDef>(definition->child(), CommonExpressionId(0));
        if (const auto *reference = dynamic_cast<const CommonExpressionRef *>(e.get()))
            return std::make_shared<CommonExpressionRef>(CommonExpressionId(0), reference->data_type(), reference->nullable(), reference->type_annotations());
        if (const auto *random = dynamic_cast<const ExpressionWithRandomSeed *>(e.get())) return random->with_new_seed(0);
        return {};
    });
}
NormalizePlan::Ptr NormalizePlan::normalize_expr_ids(const Ptr &plan) {
    if (!plan) throw std::invalid_argument("null NormalizePlan plan");
    return plan->transform_all_expressions([](const Expr &e) -> std::optional<Expr> {
        if (const auto *s = dynamic_cast<const ScalarSubquery *>(e.get()))
            return std::make_shared<ScalarSubquery>(normalize_expr_ids(s->plan()),s->outer_attrs(),ExprId(0),s->join_cond(),s->hint(),s->may_have_count_bug(),s->need_single_join());
        if (const auto *s = dynamic_cast<const LateralSubquery *>(e.get()))
            return std::make_shared<LateralSubquery>(normalize_expr_ids(s->plan()),s->outer_attrs(),ExprId(0),s->join_cond(),s->hint());
        if (const auto *s = dynamic_cast<const Exists *>(e.get()))
            return std::make_shared<Exists>(normalize_expr_ids(s->plan()),s->outer_attrs(),ExprId(0),s->join_cond(),s->hint());
        if (const auto *s = dynamic_cast<const ListQuery *>(e.get()))
            return std::make_shared<ListQuery>(normalize_expr_ids(s->plan()),s->outer_attrs(),ExprId(0),s->num_cols(),s->join_cond(),s->hint(),s->legacy_in_subquery_nullability());
        if (const auto *a = dynamic_cast<const AttributeReference *>(e.get())) return normalized_attribute(*a);
        if (const auto *a = dynamic_cast<const Alias *>(e.get())) return normalized_alias(*a);
        if (const auto *outer = dynamic_cast<const OuterReference *>(e.get())) {
            if (const auto *a = dynamic_cast<const AttributeReference *>(outer->expression().get())) return std::make_shared<OuterReference>(normalized_attribute(*a));
            if (const auto *a = dynamic_cast<const Alias *>(outer->expression().get())) return std::make_shared<OuterReference>(normalized_alias(*a));
        }
        if (const auto *a = dynamic_cast<const AggregateExpression *>(e.get()))
            return std::make_shared<AggregateExpression>(a->aggregate_function(),a->mode(),a->is_distinct(),a->filter(),ExprId(0));
        if (const auto *v = dynamic_cast<const NamedLambdaVariable *>(e.get()))
            return std::make_shared<NamedLambdaVariable>(v->name(),v->data_type(),v->nullable(),ExprId(0),NamedLambdaVariable::Identity{},v->type_annotations());
        return {};
    });
}
Expression::Ptr NormalizePlan::rewrite_binary_comparison(const Expr &condition) {
    if (const auto *c = dynamic_cast<const EqualTo *>(condition.get())) {
        if (c->left()->hash_code()>c->right()->hash_code()) return std::make_shared<EqualTo>(c->right(),c->left());
        return condition;
    }
    if (const auto *c = dynamic_cast<const EqualNullSafe *>(condition.get())) {
        if (c->left()->hash_code()>c->right()->hash_code()) return std::make_shared<EqualNullSafe>(c->right(),c->left());
        return condition;
    }
    if (const auto *c = dynamic_cast<const GreaterThan *>(condition.get()); c && c->left()->hash_code()>c->right()->hash_code()) return std::make_shared<LessThan>(c->right(),c->left());
    if (const auto *c = dynamic_cast<const LessThan *>(condition.get()); c && c->left()->hash_code()>c->right()->hash_code()) return std::make_shared<GreaterThan>(c->right(),c->left());
    if (const auto *c = dynamic_cast<const GreaterThanOrEqual *>(condition.get()); c && c->left()->hash_code()>c->right()->hash_code()) return std::make_shared<LessThanOrEqual>(c->right(),c->left());
    if (const auto *c = dynamic_cast<const LessThanOrEqual *>(condition.get()); c && c->left()->hash_code()>c->right()->hash_code()) return std::make_shared<GreaterThanOrEqual>(c->right(),c->left());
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
        for (size_t i=1;i<rewritten.size();++i) combined = std::make_shared<And>(combined,rewritten[i]);
        return normalized_condition(combined);
    };
    return plan->transform([&](const Ptr &p) -> std::optional<Ptr> {
        if (const auto *f = dynamic_cast<const Filter *>(p.get())) return std::make_shared<Filter>(condition(f->condition()),f->child(),f->projection_options());
        if (const auto *s = dynamic_cast<const Sample *>(p.get())) return std::make_shared<Sample>(s->lower_bound(),s->upper_bound(),s->with_replacement(),0,s->child());
        if (const auto *j = dynamic_cast<const Join *>(p.get()); j && j->condition()) {
            auto type = j->join_type();
            if (const auto *existence = dynamic_cast<const ExistenceJoin *>(type.get())) {
                const auto *attribute = dynamic_cast<const AttributeReference *>(existence->exists().get());
                if (!attribute) throw UnsupportedPlanNormalization("ExistenceJoin requires AttributeReference");
                type = std::make_shared<ExistenceJoin>(normalized_attribute(*attribute));
            }
            return std::make_shared<Join>(j->left(),j->right(),type,condition(*j->condition()),j->hint());
        }
        if (const auto *local = dynamic_cast<const LocalRelation *>(p.get()); local && local->data() && local->data()->row_count()!=0)
            throw UnsupportedPlanNormalization("nonempty LocalRelation native comparable data projection");
        if (const auto *command = dynamic_cast<const KeepAnalyzedQuery *>(p.get());
            command && dynamic_cast<const Command *>(p.get())) return command->store_analyzed_query();
        if (auto d = std::dynamic_pointer_cast<const CTERelationDef>(p)) return cte_ids.normalize_def(d);
        if (auto r = std::dynamic_pointer_cast<const CTERelationRef>(p)) return cte_ids.normalize_ref(r);
        return {};
    });
}
std::shared_ptr<const CTERelationDef> CteIdNormalizer::normalize_def(const std::shared_ptr<const CTERelationDef> &d) {
    if (!d) throw std::invalid_argument("null CTE definition");
    const auto next = counter_;
    struct Increment { int64_t &counter; ~Increment() { ++counter; } } increment{counter_};
    mapping_.insert_or_assign(d->id(),next);
    return std::make_shared<CTERelationDef>(d->child(),next,d->original_plan_with_predicates(),d->under_subquery());
}
std::shared_ptr<const CTERelationRef> CteIdNormalizer::normalize_ref(const std::shared_ptr<const CTERelationRef> &r) const {
    if (!r) throw std::invalid_argument("null CTE reference");
    const auto found = mapping_.find(r->cte_id());
    if (found==mapping_.end()) return r;
    return std::make_shared<CTERelationRef>(found->second,r->resolved(),r->output(),r->is_streaming(),r->stats_opt(),r->recursive());
}
} // namespace cspark::catalyst
