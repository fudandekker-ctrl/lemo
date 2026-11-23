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
#include "cspark/catalyst/expressions/sub_expr_utils.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
namespace cspark::catalyst {
Expression::Children SubExprUtils::get_outer_references(const Expression &expression) {
    Expression::Children result;
    std::function<void(const Expression &)> collect = [&](const Expression &node) {
        if (const auto *aggregate = dynamic_cast<const AggregateExpression *>(&node); aggregate && contains_outer(node)) {
            if (!aggregate->references().empty()) {
                throw AnalysisException("UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.AGGREGATE_FUNCTION_MIXED_OUTER_LOCAL_REFERENCES",
                    "0A000", {{"function", aggregate->sql()}}, aggregate->origin(),
                    "Aggregate function mixes outer and local references");
            }
            result.push_back(strip_outer_reference(node));
        } else if (const auto *outer = dynamic_cast<const OuterReference *>(&node)) {
            result.push_back(outer->expression());
        } else {
            for (const auto &child : node.children()) collect(*child);
        }
    };
    collect(expression);
    return result;
}
} // namespace cspark::catalyst
