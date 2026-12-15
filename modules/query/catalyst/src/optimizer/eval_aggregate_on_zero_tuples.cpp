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
namespace {
using Expr = Expression::Ptr;
struct Aliases : AliasHelper { using AliasHelper::trim_aliases; };
Expr null_literal(const Expr &expression) {
    auto access = CurrentAccess::get();
    return NodeFactory<Literal>::make(access, duckdb::Value(expression->data_type()), expression->type_annotations());
}
Expr evaluate(const Expr &expression, const ConstantEvaluator &evaluator) {
    auto rewritten = expression->transform([](const Expr &e) -> std::optional<Expr> {
        if (const auto aggregate = CurrentAccess::get().cast<const AggregateExpression>(e)) {
            if (!aggregate->aggregate_function()->resolved()) throw std::invalid_argument("empty-input aggregate requires current native binding");
            const auto result = aggregate->aggregate_function()->default_result();
            return result ? Expr(result) : null_literal(aggregate);
        }
        if (CurrentAccess::get().cast<const AttributeReference>(e)) return null_literal(e);
        return {};
    });
    const auto trimmed = Aliases::trim_aliases(rewritten);
    // Substitution may already have produced the engine's literal default.
    // Preserve that value and its annotations without compiling it again.
    if (CurrentAccess::get().cast<const Literal>(trimmed)) return trimmed;
    if (!trimmed->foldable()) return rewritten;
    if (!evaluator) throw std::invalid_argument("empty-input aggregate requires native constant evaluator");
    const auto result = evaluator(trimmed->fresh_copy_if_contains_stateful_expression());
    if (const auto error = result.error()) std::rethrow_exception(error);
    if (!result.value()) throw std::invalid_argument("native evaluator cannot evaluate foldable empty-input aggregate");
    if (!result.value()->type().EqualsIncludingCollation(trimmed->data_type())) throw std::logic_error("empty-input aggregate native result type mismatch");
    auto access = CurrentAccess::get();
    return NodeFactory<Literal>::make(access, *result.value(),trimmed->type_annotations());
}
}
AttributeMap<Expression::Ptr> RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(const Aggregate &aggregate, const ConstantEvaluator &evaluator) {
    AttributeMap<Expr>::Entries result;
    for (const auto &expression : aggregate.aggregate_expressions()) {
        Expr value;
        if (CurrentAccess::get().cast<const AttributeReference>(expression)) value = null_literal(expression);
        else if (const auto alias = CurrentAccess::get().cast<const Alias>(expression)) {
            if (CurrentAccess::get().cast<const AttributeReference>(alias->child())) value = null_literal(alias);
            else if (CurrentAccess::get().cast<const Literal>(alias->child())) value = alias->child();
        }
        if (!value) value = evaluate(expression,evaluator);
        result.emplace_back(expression->to_attribute(),std::move(value));
    }
    return AttributeMap<Expr>(std::move(result));
}
} // namespace lemo::catalyst
