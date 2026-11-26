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
namespace lemo::catalyst {
RewriteCorrelatedScalarSubquery::SplitSubquery RewriteCorrelatedScalarSubquery::split_subquery(const LogicalPlan::Ptr &plan) {
    if (!plan) throw std::invalid_argument("null scalar subquery plan");
    SplitSubquery result;
    auto bottom = plan;
    for (;;) {
        if (const auto filter = CurrentAccess::get().cast<const Filter>(bottom)) {
            if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(filter->child())) {
                result.having = filter; result.aggregate = aggregate; return result;
            }
        }
        if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(bottom)) { result.aggregate = aggregate; return result; }
        if (CurrentAccess::get().cast<const Project>(bottom) || CurrentAccess::get().cast<const SubqueryAlias>(bottom)) {
            result.top_part.push_back(bottom); bottom = bottom->children()[0]; continue;
        }
        const auto rows = bottom->max_rows();
        if (rows && *rows <= 1) return result;
        if (const auto filter = CurrentAccess::get().cast<const Filter>(bottom))
            throw CorrelatedSubqueryOperatorError(filter->child()->tree_string(), " below filter");
        throw CorrelatedSubqueryOperatorError(bottom->tree_string());
    }
}
} // namespace lemo::catalyst
