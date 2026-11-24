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
#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/equivalent_expressions.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"

namespace cspark::catalyst {
namespace {
std::optional<Expression::Ptr> conjunction(const Expression::Children &expressions) {
    if (expressions.empty()) return {};
    auto access = CurrentAccess::get();
    auto result = expressions.front();
    for (size_t i = 1; i < expressions.size(); ++i) result = NodeFactory<And>::make(access, result, expressions[i]);
    return result;
}
Expression::Ptr default_key_literal(const Expression::Ptr &key, const ExtractEquiJoinKeys::DefaultLiteralFactory &factory) {
    const auto type = key->data_type();
    const auto annotations = key->type_annotations();
    if (!factory) throw std::logic_error("native default Literal factory is required for EqualNullSafe join keys");
    auto literal = factory(key);
    if (!literal || !literal->data_type().EqualsIncludingCollation(type) ||
        !same_type_annotations(literal->type_annotations(), annotations) ||
        (literal->nullable() && type.id() != duckdb::LogicalTypeId::SQLNULL))
        throw std::logic_error("native default Literal does not preserve join-key type/non-NULL contract");
    return literal;
}
}
std::optional<ExtractEquiJoinKeys::Result> ExtractEquiJoinKeys::unapply(const Join &join, const DefaultLiteralFactory &factory) {
    auto access = CurrentAccess::get();
    const auto predicates = join.condition() ? split_conjunctive_predicates(*join.condition()) : Expression::Children{};
    Expression::Children left_keys, right_keys;
    for (const auto &predicate : predicates) {
        if (const auto equal = CurrentAccess::get().cast<const EqualTo>(predicate)) {
            const auto &l = equal->left(); const auto &r = equal->right();
            if (l->references().empty() || r->references().empty()) continue;
            if (can_evaluate(l, *join.left()) && can_evaluate(r, *join.right())) { left_keys.push_back(l); right_keys.push_back(r); }
            else if (can_evaluate(l, *join.right()) && can_evaluate(r, *join.left())) { left_keys.push_back(r); right_keys.push_back(l); }
        } else if (const auto equal = CurrentAccess::get().cast<const EqualNullSafe>(predicate)) {
            Expression::Ptr l = equal->left(), r = equal->right();
            if (!(can_evaluate(l, *join.left()) && can_evaluate(r, *join.right()))) {
                if (!(can_evaluate(l, *join.right()) && can_evaluate(r, *join.left()))) continue;
                std::swap(l, r);
            }
            // Preserve factory evaluation order and source pair order.
            auto left_default = default_key_literal(l, factory);
            left_keys.push_back(NodeFactory<Coalesce>::make(access, Expression::Children{l, left_default}));
            auto right_default = default_key_literal(r, factory);
            right_keys.push_back(NodeFactory<Coalesce>::make(access, Expression::Children{r, right_default}));
            left_keys.push_back(NodeFactory<IsNull>::make(access, l));
            right_keys.push_back(NodeFactory<IsNull>::make(access, r));
        }
    }
    Expression::Children keys_predicates, other_predicates;
    // Source performs this second pass independently of expanded key building.
    for (const auto &predicate : predicates) {
        bool on_keys = false;
        const auto ordinary = CurrentAccess::get().cast<const EqualTo>(predicate);
        if (!(ordinary && (ordinary->left()->references().empty() || ordinary->right()->references().empty()))) {
            if (auto equality = Equality::unapply(*predicate)) {
                const auto &l = equality->first; const auto &r = equality->second;
                on_keys = (can_evaluate(l, *join.left()) && can_evaluate(r, *join.right())) ||
                          (can_evaluate(l, *join.right()) && can_evaluate(r, *join.left()));
            }
        }
        (on_keys ? keys_predicates : other_predicates).push_back(predicate);
    }
    if (left_keys.empty()) return {};
    return Result{join.join_type(), std::move(left_keys), std::move(right_keys), conjunction(other_predicates),
        conjunction(keys_predicates), join.left(), join.right(), join.hint()};
}
std::optional<ExtractSingleColumnNullAwareAntiJoin::Result> ExtractSingleColumnNullAwareAntiJoin::unapply(
    const Join &join, bool enabled) {
    if (!CurrentAccess::get().cast<const LeftAnti>(join.join_type()) || !join.condition()) return {};
    const auto either = CurrentAccess::get().cast<const Or>((*join.condition()));
    if (!either) return {};
    const auto equal = CurrentAccess::get().cast<const EqualTo>(either->left());
    const auto null = CurrentAccess::get().cast<const IsNull>(either->right());
    if (!equal || !null) return {};
    const auto other = CurrentAccess::get().cast<const EqualTo>(null->child());
    if (!other || !enabled || !equal->semantic_equals(*other)) return {};
    const auto &l = equal->left(); const auto &r = equal->right();
    if (can_evaluate(l, *join.left()) && can_evaluate(r, *join.right())) return Result{{l},{r}};
    if (can_evaluate(l, *join.right()) && can_evaluate(r, *join.left())) return Result{{r},{l}};
    return {};
}
LogicalPlan::Ptr NodeWithOnlyDeterministicProjectAndFilter::unapply(const LogicalPlan::Ptr &plan) {
    if (!plan) throw std::invalid_argument("null deterministic project/filter pattern input");
    auto current = plan;
    while (true) {
        if (const auto project = CurrentAccess::get().cast<const Project>(current)) {
            bool deterministic = true;
            for (const auto &expression : project->project_list()) {
                if (!expression->deterministic()) { deterministic = false; break; }
            }
            if (deterministic) { current = project->child(); continue; }
        } else if (const auto filter = CurrentAccess::get().cast<const Filter>(current)) {
            if (filter->condition()->deterministic()) { current = filter->child(); continue; }
        }
        return current;
    }
}
ExtractFiltersAndInnerJoins::Result ExtractFiltersAndInnerJoins::flatten_join(
    const LogicalPlan::Ptr &plan, PlanningBorrow<const InnerLike> parent_join_type) {
    if (!plan || !parent_join_type) throw std::invalid_argument("null join pattern input or parent type");
    if (const auto join = CurrentAccess::get().cast<const Join>(plan)) {
        const auto inner = CurrentAccess::get().cast<const InnerLike>(join->join_type());
        if (inner && join->hint() == JoinHint::NONE) {
            auto result = flatten_join(join->left(), inner);
            result.inputs.emplace_back(join->right(), inner);
            if (join->condition()) {
                auto predicates = split_conjunctive_predicates(*join->condition());
                result.conditions.insert(result.conditions.end(), predicates.begin(), predicates.end());
            }
            return result;
        }
    } else if (const auto filter = CurrentAccess::get().cast<const Filter>(plan)) {
        const auto join = CurrentAccess::get().cast<const Join>(filter->child());
        if (join && CurrentAccess::get().cast<const InnerLike>(join->join_type()) && join->hint() == JoinHint::NONE) {
            // Deliberately use the default Inner parent here, as in the source.
            auto result = flatten_join(filter->child());
            auto predicates = split_conjunctive_predicates(filter->condition());
            result.conditions.insert(result.conditions.end(), predicates.begin(), predicates.end());
            return result;
        }
    }
    return {{{plan, std::move(parent_join_type)}}, {}};
}
std::optional<ExtractFiltersAndInnerJoins::Result> ExtractFiltersAndInnerJoins::unapply(
    const LogicalPlan::Ptr &plan) {
    if (!plan) throw std::invalid_argument("null join pattern input");
    if (const auto filter = CurrentAccess::get().cast<const Filter>(plan)) {
        const auto join = CurrentAccess::get().cast<const Join>(filter->child());
        if (join && CurrentAccess::get().cast<const InnerLike>(join->join_type()) && join->hint() == JoinHint::NONE)
            return flatten_join(plan);
    } else if (const auto join = CurrentAccess::get().cast<const Join>(plan)) {
        // Source unapply matches every unhinted Join. A non-InnerLike Join is
        // returned as one opaque input by flattenJoin, not expanded or rejected.
        if (join->hint() == JoinHint::NONE) return flatten_join(plan);
    }
    return {};
}
std::optional<PhysicalAggregation::Result> PhysicalAggregation::unapply(const LogicalPlan::Ptr &plan) {
    const auto aggregate = CurrentAccess::get().cast<const Aggregate>(plan);
    if (!aggregate) return {};
    auto access = CurrentAccess::get();
    auto equivalent = NodeFactory<EquivalentExpressions>::make(access);
    Result result;
    result.child = aggregate->child();
    for (const auto &expression : aggregate->aggregate_expressions()) {
        expression->foreach([&](const Expression::Ptr &node) {
            if (auto item = CurrentAccess::get().cast<const AggregateExpression>(node))
                if (!equivalent->add_expr(item)) result.aggregate_expressions.push_back(std::move(item));
        });
    }
    std::unordered_map<Expression::Ptr, PlanningBorrow<const NamedExpression>, ExpressionHash, StructuralExpressionEquals> groups;
    for (const auto &expression : aggregate->grouping_expressions()) {
        auto named = CurrentAccess::get().cast<const NamedExpression>(expression);
        if (!named) named = NodeFactory<Alias>::make(access, expression, expression->simple_string());
        result.grouping_expressions.push_back(named);
        // Source toMap uses structural keys with the last duplicate winning.
        groups[expression] = named;
    }
    for (const auto &expression : aggregate->aggregate_expressions()) {
        auto rewritten = expression->transform_down([&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
            if (const auto item = CurrentAccess::get().cast<const AggregateExpression>(node)) {
                const auto state = equivalent->get_expr_state(node);
                return state ? CurrentAccess::get().cast<const AggregateExpression>(state->expression())->result_attribute() : item->result_attribute();
            }
            if (!node->foldable()) {
                for (const auto &group : groups)
                    if (group.first->semantic_equals(*node)) return group.second->to_attribute();
            }
            return {};
        });
        auto named = CurrentAccess::get().cast<const NamedExpression>(rewritten);
        if (!named) throw std::logic_error("PhysicalAggregation result must remain a NamedExpression");
        result.result_expressions.push_back(std::move(named));
    }
    return result;
}
std::optional<PhysicalWindow::Result> PhysicalWindow::unapply(const LogicalPlan::Ptr &plan) {
    const auto window = CurrentAccess::get().cast<const Window>(plan);
    if (!window) return {};
    const auto &windows = window->window_expressions();
    if (windows.empty())
        throw AnalysisException("_LEGACY_ERROR_TEMP_1213", "", {{"expr", window->tree_string()}},
                                window->origin(), "Window expression is empty");
    const auto type = catalyst::window_function_type(windows.front());
    for (size_t i = 1; i < windows.size(); ++i) {
        if (type != catalyst::window_function_type(windows[i])) {
            std::string rendered;
            for (const auto &expression : windows) {
                if (!rendered.empty()) rendered += ", ";
                rendered += expression->simple_string();
            }
            throw AnalysisException("_LEGACY_ERROR_TEMP_1214", "", {{"windowExpressions", rendered}},
                                    window->origin(), "Found different window function type");
        }
    }
    return Result{type, windows, window->partition_spec(), window->order_spec(), window->child()};
}
} // namespace cspark::catalyst
