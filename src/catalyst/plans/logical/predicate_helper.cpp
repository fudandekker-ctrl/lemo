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
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/list_query.hpp"
#include "cspark/catalyst/expressions/exists.hpp"

namespace cspark::catalyst {
bool PredicateHelper::can_evaluate_within_join(const Expression::Ptr &expression) {
    if (!expression->deterministic()) return false;
    if (CurrentAccess::get().cast<const ListQuery>(expression) || CurrentAccess::get().cast<const Exists>(expression)) return false;
    if (CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(expression)) return expression->children().empty();
    if (CurrentAccess::get().cast<const AttributeReference>(expression)) return true;
    // Spark's PythonUDF bypass is specific to its separate Python execution
    // operators, which are outside this native backend. DuckDB callables use
    // their native determinism facts and ordinary recursive child checks.
    if (dynamic_cast<const detail::UnevaluableMarker *>(&*expression)) return false;
    for (const auto &child : expression->children()) if (!can_evaluate_within_join(child)) return false;
    return true;
}
} // namespace cspark::catalyst
