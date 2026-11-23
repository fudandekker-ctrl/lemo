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
namespace cspark::catalyst {
struct PullupCorrelatedPredicatesOptions {
    bool decorrelate_inner_query_enabled = true;
    bool legacy_scalar_subquery_count_bug_handling = false;
    bool scalar_subquery_use_single_join = true;
    bool legacy_exists_in_incorrect_count_handling = false;
    bool decorrelate_predicate_subqueries_in_join_condition = true;
};
class PullupCorrelatedPredicates final : public Rule<LogicalPlan> {
public:
    explicit PullupCorrelatedPredicates(DecorrelateInnerQueryServices services, PullupCorrelatedPredicatesOptions options = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.PullupCorrelatedPredicates"), services_(std::move(services)), options_(options) {}
    Ptr apply(const Ptr &) const override;
private:
    static std::pair<Ptr,Expression::Children> pull_out_correlated_predicates(const Ptr &, const Ptr &);
    static bool guaranteed_to_return_one_row(const Ptr &);
    Ptr rewrite_subqueries(const Ptr &) const;
    const DecorrelateInnerQueryServices services_;
    const PullupCorrelatedPredicatesOptions options_;
};
} // namespace cspark::catalyst
