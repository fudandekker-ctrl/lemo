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
#include "lemo/catalyst/optimizer/null_propagation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/objects/assert_not_null.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
namespace lemo::catalyst {
namespace {
using Expr = Expression::Ptr;
bool null_literal(const Expr &expression) { const auto *literal = dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); return literal && literal->value().IsNull(); }
Expr typed_null(const Expr &expression) { return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(expression->data_type()), expression->type_annotations()); }(); }
bool long_zero(const Expr &expression) {
    const auto *literal = dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    return literal && literal->data_type() == duckdb::LogicalType::BIGINT && !literal->value().IsNull() && literal->value().GetValue<int64_t>() == 0;
}
}
Expression::Ptr NullPropagation::zero(const Expr &expression) const { return cast([&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::BIGINT(0)); }(), expression->data_type()); }
std::optional<Expression::Ptr> NullPropagation::propagate(const Expr &expression) const {
    if (const auto *window = dynamic_cast<const WindowExpression *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
        if (const auto *conversion = dynamic_cast<const Cast *>([&] { const auto planning_checked_borrow = window->window_function(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
            if (long_zero(conversion->child()) && window->window_spec()->deterministic() &&
                    !window->window_spec()->throwable()) return zero(expression);
    if (const auto *aggregate = dynamic_cast<const AggregateExpression *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        const auto &function = aggregate->aggregate_function();
        if (!bindings().is_count && function->tree_pattern_bits().contains_pattern(TreePattern::COUNT))
            throw std::logic_error("native Count identity adapter is not configured");
        if (bindings().is_count && bindings().is_count(*function)) {
            const auto &args = function->children();
            if (std::all_of(args.begin(), args.end(), null_literal) && (!aggregate->filter() ||
                    ((*aggregate->filter())->deterministic() && !(*aggregate->filter())->throwable()))) return zero(expression);
            if (!aggregate->is_distinct() && std::none_of(args.begin(), args.end(), [](const Expr &e) { return e->nullable() || !e->deterministic() || e->throwable(); })) {
                if (!bindings().count) throw std::logic_error("native Count binding is not configured");
                auto one = [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(1)); }(); auto count = bindings().count(one);
                if (!count || !count->resolved() || !bindings().is_count(*count) || count->children().size() != 1 ||
                    !count->children()[0]->fast_equals(*one) || !count->data_type().EqualsIncludingCollation(expression->data_type()))
                    throw std::logic_error("native Count factory returned an incompatible descriptor");
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<AggregateExpression>::make(access, count, aggregate->mode(), aggregate->is_distinct(), aggregate->filter(), aggregate->result_id()); }();
            }
        }
    }
    if (const auto *check = dynamic_cast<const IsNull *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) if (!check->child()->nullable() && check->child()->deterministic() && !check->child()->throwable()) return Literal::false_literal();
    if (const auto *check = dynamic_cast<const IsNotNull *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) if (!check->child()->nullable() && check->child()->deterministic() && !check->child()->throwable()) return Literal::true_literal();
    if (const auto *equal = dynamic_cast<const EqualNullSafe *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        // A native null check may skip evaluation that the comparison requires.
        if (equal->binding_matches_input() && !equal->throwable()) {
            if (null_literal(equal->left())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<IsNull>::make(access, equal->right()); }();
            if (null_literal(equal->right())) return [&] { auto access = CurrentAccess::get(); return NodeFactory<IsNull>::make(access, equal->left()); }();
        }
    }
    if (const auto *assertion = dynamic_cast<const AssertNotNull *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) if (!assertion->child()->nullable()) return assertion->child();
    if (const auto *coalesce = dynamic_cast<const Coalesce *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        Expression::Children remaining;
        for (const auto &child : coalesce->children()) if (!null_literal(child)) remaining.push_back(child);
        if (remaining.empty()) return typed_null(expression);
        if (remaining.size() == 1) return remaining.front();
        for (size_t i = 0; i < remaining.size(); ++i) if (!remaining[i]->nullable()) { remaining.resize(i + 1); break; }
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Coalesce>::make(access, std::move(remaining)); }();
    }
    if (const auto *in = dynamic_cast<const In *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        if (!in->binding_matches_input()) return {};
        if (in->legacy_null_in_empty_behavior() != options_value().legacy()) throw std::invalid_argument("IN and NullPropagation query configuration differ");
        if (in->list().empty() && !options_value().legacy()) return Literal::false_literal();
        if (null_literal(in->value()) && (!in->list().empty() || options_value().legacy())) {
            // Spark skips the list for a NULL probe; native DuckDB IN evaluates it.
            // Elimination must not discard native errors or volatile computation.
            // The existing empty-list/legacy branches have no list to discard.
            if (!in->list().empty() && (!in->deterministic() || in->throwable())) return {};
            return typed_null(expression);
        }
    }
    if (const auto *in = dynamic_cast<const InSubquery *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        if (in->binding_matches_input() && in->values().size() == 1 && null_literal(in->values()[0])) {
            const auto query = in->query();
            // Neither elimination nor a fresh Exists may discard correlation
            // metadata or a nondeterministic subquery computation.
            if (query->is_correlated() || !query->join_cond().empty() || !query->deterministic()) return {};
            // Plan references are not ordinary expression children. Protect
            // known expression errors, including those in nested subqueries;
            // this does not certify scans or other operator failures.
            bool has_throwable_expression = false;
            query->plan()->foreach_with_subqueries([&](const Ptr &node) {
                for (const auto &item : node->expressions())
                    has_throwable_expression |= item->throwable();
            });
            if (has_throwable_expression) return {};
            if (options_value().legacy()) {
                // Expression-level throwable facts do not prove a scan or
                // another relational operator cannot fail. Only a resolved
                // in-memory leaf may be discarded without executing Exists.
                const auto local = CurrentAccess::get().cast<const LocalRelation>(query->plan());
                if (!local || !local->resolved()) return {};
                return typed_null(expression);
            }
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<If>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Exists>::make(access, query->plan()); }(), typed_null(expression), Literal::false_literal()); }();
        }
    }
    // Null intolerance describes the result, not whether earlier native inputs
    // execute before a NULL argument short-circuits the function.
    if (expression->null_intolerant() && expression->deterministic() && !expression->throwable() &&
            [&] { const auto planning_range_0 = expression->children(); return std::any_of(planning_range_0.begin(), planning_range_0.end(), null_literal); }()) return typed_null(expression);
    return {};
}
LogicalPlan::Ptr NullPropagation::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null NullPropagation plan");
    const auto relevant = [](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::NULL_CHECK) || bits.contains_pattern(TreePattern::NULL_LITERAL) || bits.contains_pattern(TreePattern::COUNT) || bits.contains_pattern(TreePattern::COALESCE) ||
            (bits.contains_pattern(TreePattern::WINDOW_EXPRESSION) && bits.contains_pattern(TreePattern::CAST) && bits.contains_pattern(TreePattern::LITERAL));
    };
    return plan->transform_with_pruning(relevant, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        // A Window result slot still requires its bound evaluator. Replacing
        // COUNT(NULL) by a scalar here would require lifting it to a Project.
        if (CurrentAccess::get().cast<const Window>(node)) return {};
        return node->map_expressions([&](const Expr &expression) {
            return expression->transform_up_with_before_and_after_rule_on_children(
                [&](const Expr &current) {
                    if (!relevant(current->tree_pattern_bits())) return false;
                    const auto window = CurrentAccess::get().cast<const WindowExpression>(current);
                    // Do not turn Count(NULL) into a scalar inside a Window
                    // whose specification prevents eliminating the wrapper.
                    return !window || (window->window_spec()->deterministic() &&
                        !window->window_spec()->throwable());
                }, rule_id(), [&](const Expr &before, const Expr &after_children) {
                    const auto candidate = before->fast_equals(*after_children) ? before : after_children;
                    return propagate(candidate).value_or(candidate);
                });
        });
    });
}
} // namespace lemo::catalyst
