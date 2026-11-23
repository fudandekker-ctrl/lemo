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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/attribute_map.hpp"
#include "cspark/catalyst/expressions/constant_evaluation.hpp"
#include "cspark/catalyst/expressions/alias_helper.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/optimizer/decorrelate_inner_query.hpp"
namespace cspark::catalyst {
struct ScalarSubqueryRewriteOptions {
    DomainJoinRewriteOptions domain;
    ConstantEvaluator evaluator;
    bool legacy_duplicate_between_input = false;
    bool legacy_incorrect_count_handling = false;
    bool testing = false;
};
class RewriteCorrelatedScalarSubquery final : public Rule<LogicalPlan>, protected AliasHelper {
public:
    explicit RewriteCorrelatedScalarSubquery(ScalarSubqueryRewriteOptions options)
        : Rule("org.apache.spark.sql.catalyst.optimizer.RewriteCorrelatedScalarSubquery"), options_(std::move(options)) {
        if (!options_.evaluator) throw std::invalid_argument("scalar rewrite requires native constant evaluator");
    }
    Ptr apply(const Ptr &) const override;
    struct SplitSubquery {
        LogicalPlan::Children top_part;
        std::shared_ptr<const Filter> having;
        std::shared_ptr<const Aggregate> aggregate;
    };
    static SplitSubquery split_subquery(const LogicalPlan::Ptr &);
    static AttributeMap<Expression::Ptr> eval_aggregate_on_zero_tuples(const Aggregate &, const ConstantEvaluator &);
private:
    using Subqueries = std::vector<std::shared_ptr<const ScalarSubquery>>;
    static Expression::Ptr extract(const Expression::Ptr &, Subqueries &);
    Expression::Ptr try_eval(const Expression::Ptr &) const;
    Expression::Ptr binding_expr(const Expression::Ptr &, const AttributeMap<Expression::Ptr> &) const;
    std::optional<Expression::Ptr> eval_subquery_on_zero_tuples(const Ptr &) const;
    std::pair<Ptr, AttributeMap<AttributePtr>> construct_left_joins(const Ptr &, const Subqueries &) const;
    static Expression::Ptr update_attrs(const Expression::Ptr &, const AttributeMap<AttributePtr> &);
    const ScalarSubqueryRewriteOptions options_;
};
} // namespace cspark::catalyst
