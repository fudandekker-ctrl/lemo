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
#include "cspark/catalyst/expressions/expr_utils.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
namespace {
std::string quoted(const Expression &e) { return AnyTreeNode::quote_json(e.sql()); }
[[noreturn]] void fail(const std::string &condition, const std::string &state,
                      std::map<std::string, std::string> parameters, Origin origin) {
    std::string message = "[" + condition + "]";
    for (const auto &p : parameters) message += " " + p.first + "=" + p.second;
    throw AnalysisException(condition, state, std::move(parameters), std::move(origin), std::move(message));
}
}
void ExprUtils::assert_valid_aggregation(const Aggregate &aggregate, const GroupingTypeCheck &check_type) {
    const auto &groups = aggregate.grouping_expressions();
    const auto grouped = [&](const Expression &e) {
        return std::any_of(groups.begin(), groups.end(), [&](const auto &g) { return g->semantic_equals(e); });
    };
    std::function<void(const Expression::Ptr &)> check_expression;
    check_expression = [&](const Expression::Ptr &expression) {
        if (const auto agg = CurrentAccess::get().cast<const AggregateExpression>(expression)) {
            for (const auto &child : agg->aggregate_function()->children()) {
                child->foreach([&](const Expression::Ptr &e) {
                    if (CurrentAccess::get().cast<const AggregateExpression>(e)) fail("NESTED_AGGREGATE_FUNCTION", "42607", {}, e->origin());
                });
                if (!child->deterministic()) fail("AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION", "42845",
                    {{"sqlExpr", quoted(*expression)}}, child->origin());
            }
            // Source does not recurse through aggregate filter here.
            return;
        }
        if (CurrentAccess::get().cast<const Attribute>(expression)) {
            if (groups.empty()) fail("MISSING_GROUP_BY", "42803", {}, aggregate.origin());
            if (!grouped(*expression)) fail("MISSING_AGGREGATION", "42803", {{"expression", quoted(*expression)},
                {"expressionAnyValue", AnyTreeNode::quote_json("any_value(" + expression->sql() + ')')}}, expression->origin());
            return;
        }
        if (const auto scalar = CurrentAccess::get().cast<const ScalarSubquery>(expression);
            scalar && !scalar->children().empty() && !grouped(*scalar))
            fail("SCALAR_SUBQUERY_IS_IN_GROUP_BY_OR_AGGREGATE_FUNCTION", "0A000", {{"sqlExpr", quoted(*scalar)}}, scalar->origin());
        if (grouped(*expression)) return;
        if (const auto window = CurrentAccess::get().cast<const WindowExpression>(expression)) {
            for (const auto &child : window->window_function()->children()) check_expression(child);
            check_expression(window->window_spec());
        } else for (const auto &child : expression->children()) check_expression(child);
    };
    for (const auto &group : groups) {
        if (AggregateExpression::contains_aggregate(*group)) fail("GROUP_BY_AGGREGATE", "42903", {{"sqlExpr", group->sql()}}, group->origin());
        if (!check_type) throw std::logic_error("native grouping type check is not configured");
        if (check_type(group->data_type()).is_failure()) fail("GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE", "42822",
            {{"sqlExpr", quoted(*group)}, {"dataType", AnyTreeNode::quote_json(group->data_type().ToString())}}, group->origin());
        if (!group->deterministic()) throw CatalystInternalError("Non-deterministic expression '" + quoted(*group) +
            "' should not appear in grouping expression.", group->origin());
    }
    for (const auto &expression : aggregate.aggregate_expressions()) check_expression(expression);
}
} // namespace cspark::catalyst
