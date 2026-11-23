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
#include "cspark/catalyst/optimizer/null_propagation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/in.hpp"
#include "cspark/catalyst/expressions/in_subquery.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/objects/assert_not_null.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
namespace cspark::catalyst {
namespace {
using Expr = Expression::Ptr;
bool null_literal(const Expr &expression) { const auto *literal = dynamic_cast<const Literal *>(expression.get()); return literal && literal->value().IsNull(); }
Expr typed_null(const Expr &expression) { return std::make_shared<Literal>(duckdb::Value(expression->data_type()), expression->type_annotations()); }
bool long_zero(const Expr &expression) {
    const auto *literal = dynamic_cast<const Literal *>(expression.get());
    return literal && literal->data_type() == duckdb::LogicalType::BIGINT && !literal->value().IsNull() && literal->value().GetValue<int64_t>() == 0;
}
}
Expression::Ptr NullPropagation::zero(const Expr &expression) const { return cast(std::make_shared<Literal>(duckdb::Value::BIGINT(0)), expression->data_type()); }
std::optional<Expression::Ptr> NullPropagation::propagate(const Expr &expression) const {
    if (const auto *window = dynamic_cast<const WindowExpression *>(expression.get()))
        if (const auto *conversion = dynamic_cast<const Cast *>(window->window_function().get()))
            if (long_zero(conversion->child()) && !window->window_spec()->throwable()) return zero(expression);
    if (const auto *aggregate = dynamic_cast<const AggregateExpression *>(expression.get())) {
        const auto &function = aggregate->aggregate_function();
        if (!bindings_.is_count && function->tree_pattern_bits().contains_pattern(TreePattern::COUNT))
            throw std::logic_error("native Count identity adapter is not configured");
        if (bindings_.is_count && bindings_.is_count(*function)) {
            const auto &args = function->children();
            if (std::all_of(args.begin(), args.end(), null_literal) && (!aggregate->filter() || !(*aggregate->filter())->throwable())) return zero(expression);
            if (!aggregate->is_distinct() && std::none_of(args.begin(), args.end(), [](const Expr &e) { return e->nullable() || e->throwable(); })) {
                if (!bindings_.count) throw std::logic_error("native Count binding is not configured");
                auto one = std::make_shared<Literal>(duckdb::Value::INTEGER(1)); auto count = bindings_.count(one);
                if (!count || !count->resolved() || !bindings_.is_count(*count) || count->children().size() != 1 ||
                    !count->children()[0]->fast_equals(*one) || !count->data_type().EqualsIncludingCollation(expression->data_type()))
                    throw std::logic_error("native Count factory returned an incompatible descriptor");
                return std::make_shared<AggregateExpression>(count, aggregate->mode(), aggregate->is_distinct(), aggregate->filter(), aggregate->result_id());
            }
        }
    }
    if (const auto *check = dynamic_cast<const IsNull *>(expression.get())) if (!check->child()->nullable() && !check->child()->throwable()) return Literal::false_literal();
    if (const auto *check = dynamic_cast<const IsNotNull *>(expression.get())) if (!check->child()->nullable() && !check->child()->throwable()) return Literal::true_literal();
    if (const auto *equal = dynamic_cast<const EqualNullSafe *>(expression.get())) {
        if (equal->binding_matches_input()) {
            if (null_literal(equal->left())) return std::make_shared<IsNull>(equal->right());
            if (null_literal(equal->right())) return std::make_shared<IsNull>(equal->left());
        }
    }
    if (const auto *assertion = dynamic_cast<const AssertNotNull *>(expression.get())) if (!assertion->child()->nullable()) return assertion->child();
    if (const auto *coalesce = dynamic_cast<const Coalesce *>(expression.get())) {
        Expression::Children remaining;
        for (const auto &child : coalesce->children()) if (!null_literal(child)) remaining.push_back(child);
        if (remaining.empty()) return typed_null(expression);
        if (remaining.size() == 1) return remaining.front();
        for (size_t i = 0; i < remaining.size(); ++i) if (!remaining[i]->nullable()) { remaining.resize(i + 1); break; }
        return std::make_shared<Coalesce>(std::move(remaining));
    }
    if (const auto *in = dynamic_cast<const In *>(expression.get())) {
        if (!in->binding_matches_input()) return {};
        if (in->legacy_null_in_empty_behavior() != options_.legacy()) throw std::invalid_argument("IN and NullPropagation query configuration differ");
        if (in->list().empty() && !options_.legacy()) return Literal::false_literal();
        if (null_literal(in->value()) && (!in->list().empty() || options_.legacy())) return typed_null(expression);
    }
    if (const auto *in = dynamic_cast<const InSubquery *>(expression.get())) {
        if (in->binding_matches_input() && in->values().size() == 1 && null_literal(in->values()[0])) {
            if (options_.legacy()) return typed_null(expression);
            if (in->query()->join_cond().empty())
                return std::make_shared<If>(std::make_shared<Exists>(in->query()->plan()), typed_null(expression), Literal::false_literal());
        }
    }
    if (expression->null_intolerant() && std::any_of(expression->children().begin(), expression->children().end(), null_literal)) return typed_null(expression);
    return {};
}
LogicalPlan::Ptr NullPropagation::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null NullPropagation plan");
    const auto relevant = [](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::NULL_CHECK) || bits.contains_pattern(TreePattern::NULL_LITERAL) || bits.contains_pattern(TreePattern::COUNT) || bits.contains_pattern(TreePattern::COALESCE) ||
            (bits.contains_pattern(TreePattern::WINDOW_EXPRESSION) && bits.contains_pattern(TreePattern::CAST) && bits.contains_pattern(TreePattern::LITERAL));
    };
    return plan->transform_with_pruning(relevant, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        return node->transform_expressions_up_with_pruning(relevant, rule_id(), [&](const Expr &e) { return propagate(e); });
    });
}
} // namespace cspark::catalyst
