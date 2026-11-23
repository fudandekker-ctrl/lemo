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
#pragma once
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/optimizer/decorrelate_inner_query.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/in_subquery.hpp"
namespace cspark::catalyst {
struct PredicateSubqueryRewriteOptions {
    DomainJoinRewriteOptions domain;
    bool legacy_exists_in_incorrect_count_handling = false;
    bool decorrelate_predicate_subqueries_in_join_condition = true;
    bool optimize_uncorrelated_in_subqueries_in_join_condition = true;
    bool wrap_exists_in_aggregate_function = true;
    std::function<std::shared_ptr<const AggregateFunction>(Expression::Ptr)> first;
};
class RewritePredicateSubquery final : public Rule<LogicalPlan> {
public:
    explicit RewritePredicateSubquery(PredicateSubqueryRewriteOptions options)
        : Rule("org.apache.spark.sql.catalyst.optimizer.RewritePredicateSubquery"), options_(std::move(options)) {}
    Ptr apply(const Ptr &) const override;
    static bool expr_contains_aggregate_in_subquery(const Expression &);
    static bool exprs_contains_aggregate_in_subquery(const Expression::Children &);
private:
    struct Rewritten { std::optional<Expression::Ptr> expression; Ptr plan; LogicalPlan::Attributes attributes; };
    static Ptr dedup_subquery(const Ptr &,const Ptr &,const std::optional<Expression::Children> &,
        const std::optional<Expression::Ptr> & = {});
    Ptr domain(const Ptr &,const Ptr &,const std::optional<Expression::Ptr> &) const;
    Ptr build_join(const Ptr &,const Ptr &,JoinType::Ptr,const std::optional<Expression::Ptr> &,const std::shared_ptr<const HintInfo> &) const;
    Expression::Children in_conditions(const InSubquery &,const Ptr &,bool value_context) const;
    Rewritten rewrite_existential(const Expression::Children &,const Ptr &) const;
    Ptr handle_unary(const std::shared_ptr<const UnaryNode> &) const;
    const PredicateSubqueryRewriteOptions options_;
};
} // namespace cspark::catalyst
