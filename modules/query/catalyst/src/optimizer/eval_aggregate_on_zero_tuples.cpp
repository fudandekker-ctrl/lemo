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
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/alias_helper.hpp"
namespace lemo::catalyst {
using Expr = Expression::Ptr;
Expression::Ptr RewriteCorrelatedScalarSubquery::try_eval(const Expr &expression, const ConstantEvaluator &evaluator) {
    const auto trimmed = trim_aliases(expression);
    // A default or a previously evaluated binding is already a native value.
    if (CurrentAccess::get().cast<const Literal>(trimmed)) return trimmed;
    if (!trimmed->foldable()) return expression;
    if (!evaluator) throw std::invalid_argument("empty-input expression requires native constant evaluator");
    const auto result = evaluator(trimmed->fresh_copy_if_contains_stateful_expression());
    if (const auto error = result.error()) std::rethrow_exception(error);
    if (!result.value()) throw std::invalid_argument("native evaluator cannot evaluate foldable empty-input expression");
    if (!result.value()->type().EqualsIncludingCollation(trimmed->data_type()))
        throw std::logic_error("empty-input native result type mismatch");
    auto access = CurrentAccess::get();
    return NodeFactory<Literal>::make(access, *result.value(), trimmed->type_annotations());
}
AttributeMap<Expression::Ptr> RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(
        const Aggregate &aggregate, const ConstantEvaluator &evaluator) {
    AttributeMap<Expr>::Entries result;
    auto access = CurrentAccess::get();
    for (const auto &expression : aggregate.aggregate_expressions()) {
        const auto rewritten = expression->transform([&](const Expr &node) -> std::optional<Expr> {
            if (const auto call = access.cast<const AggregateExpression>(node)) {
                const auto value = call->aggregate_function()->checked_default_result();
                return value ? value : Literal::null_for(*call);
            }
            if (access.cast<const AttributeReference>(node)) return Literal::null_for(*node);
            return {};
        });
        result.emplace_back(expression->to_attribute(), try_eval(rewritten, evaluator));
    }
    return AttributeMap<Expr>(std::move(result));
}
} // namespace lemo::catalyst
