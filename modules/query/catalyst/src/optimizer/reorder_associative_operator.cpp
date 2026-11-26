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
// C++ adaptation of Apache Spark 4.0.1,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e (expressions.scala).
#include "lemo/catalyst/optimizer/reorder_associative_operator.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"

namespace lemo::catalyst {
namespace {
using Expr = Expression::Ptr;
bool integral_literal(const Expr &expression, int value) {
    const auto literal = CurrentAccess::get().cast<const Literal>(expression);
    if (!literal || literal->value().IsNull()) return false;
    switch (literal->data_type().id()) {
    case duckdb::LogicalTypeId::TINYINT: return literal->value().GetValue<int8_t>() == value;
    case duckdb::LogicalTypeId::SMALLINT: return literal->value().GetValue<int16_t>() == value;
    case duckdb::LogicalTypeId::INTEGER: return literal->value().GetValue<int32_t>() == value;
    case duckdb::LogicalTypeId::BIGINT: return literal->value().GetValue<int64_t>() == value;
    default: return false;
    }
}
bool source_integral(const duckdb::LogicalType &type) {
    if (type.HasAlias()) return false;
    const auto id = type.id();
    return id == duckdb::LogicalTypeId::TINYINT || id == duckdb::LogicalTypeId::SMALLINT ||
        id == duckdb::LogicalTypeId::INTEGER || id == duckdb::LogicalTypeId::BIGINT;
}
}
LogicalPlan::Ptr ReorderAssociativeOperator::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ReorderAssociativeOperator plan");
    const auto relevant = [](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::BINARY_ARITHMETIC); };
    return plan->transform_with_pruning(relevant, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        auto access = CurrentAccess::get();
        const auto aggregate = access.cast<const Aggregate>(node);
        const ExpressionSet groups(aggregate ? aggregate->grouping_expressions() : Expression::Children{});
        return node->transform_expressions_down_with_pruning(relevant, unknown_rule_id,
            [&](const Expr &expression) -> std::optional<Expr> {
                const auto arithmetic = access.cast<const BinaryArithmetic>(expression);
                if (!arithmetic || (!access.cast<const Add>(expression) && !access.cast<const Multiply>(expression)) ||
                    !arithmetic->resolved() || !arithmetic->binding_matches_input() ||
                    !arithmetic->deterministic() || !source_integral(arithmetic->data_type())) return {};
                const bool add = arithmetic->kind() == BinaryArithmeticKind::Add;
                // These identities neither reorder inputs nor discard a nonliteral
                // computation. Check the bound output type before removing the call.
                const int identity = add ? 0 : 1;
                if (integral_literal(arithmetic->right(), identity) &&
                    arithmetic->left()->data_type().EqualsIncludingCollation(arithmetic->data_type())) return arithmetic->left();
                if (integral_literal(arithmetic->left(), identity) &&
                    arithmetic->right()->data_type().EqualsIncludingCollation(arithmetic->data_type())) return arithmetic->right();
                // Checked native arithmetic can overflow at an intermediate node.
                // Spark's integral-type test alone does not establish associativity.
                if (!arithmetic->function() || !arithmetic->function()->can_reassociate()) return {};
                Expression::Children literals, others;
                const auto flatten = [&](const auto &self, const Expr &current) -> void {
                    const auto child = access.cast<const BinaryArithmetic>(current);
                    if (child && child->kind() == arithmetic->kind() && child->eval_mode() == arithmetic->eval_mode() &&
                        child->binding_matches_input() && child->function() && child->function()->can_reassociate() &&
                        child->data_type().EqualsIncludingCollation(arithmetic->data_type()) && !groups.contains(current)) {
                        self(self, child->left()); self(self, child->right());
                    } else if (access.cast<const Literal>(current)) literals.push_back(current);
                    else others.push_back(current);
                };
                flatten(flatten, expression);
                if (literals.empty()) return {};
                const auto bind = binder();
                if (!bind) throw std::logic_error("ReorderAssociativeOperator requires native arithmetic binding");
                const auto combine = [&](const Expression::Children &items) -> Expr {
                    Expr result = items.front();
                    for (size_t i = 1; i < items.size(); ++i) {
                        PlanningBorrow<const BinaryArithmetic> request;
                        if (add) request = NodeFactory<Add>::make(access, result, items[i], arithmetic->eval_mode());
                        else request = NodeFactory<Multiply>::make(access, result, items[i], arithmetic->eval_mode());
                        const auto bound = bind(request);
                        if (!bound || typeid(*bound) != typeid(*request) || !bound->binding_matches_input() ||
                            bound->left() != result || bound->right() != items[i] ||
                            bound->eval_mode() != arithmetic->eval_mode() ||
                            !bound->data_type().EqualsIncludingCollation(arithmetic->data_type()))
                            throw std::logic_error("invalid native associative arithmetic binding");
                        result = bound;
                    }
                    return result;
                };
                const auto constant = combine(literals);
                if (others.empty()) return constant;
                if (!add && integral_literal(constant, 0) && !arithmetic->nullable() && !arithmetic->throwable()) return constant;
                const auto variable = combine(others);
                if (integral_literal(constant, identity)) return variable;
                return combine(Expression::Children{variable, constant});
            });
    });
}
} // namespace lemo::catalyst
