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
#include "lemo/catalyst/optimizer/simplify_conditionals.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <algorithm>

namespace lemo::catalyst {
namespace {
using Expr = Expression::Ptr;
bool boolean_literal(const Expr &expression, bool value) {
    const auto *literal = dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    return literal && !literal->value().IsNull() &&
        literal->data_type().id() == duckdb::LogicalTypeId::BOOLEAN &&
        literal->value().GetValue<bool>() == value;
}
bool null_literal(const Expr &expression) {
    const auto *literal = dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    return literal && literal->value().IsNull();
}
bool false_or_null(const Expr &expression) {
    return boolean_literal(expression, false) || null_literal(expression);
}
bool discardable_condition(const Expr &expression) {
    // Plan expressions can fail in their query (notably scalar cardinality).
    // Their row-expression children do not certify that plan as nonthrowing.
    return expression->deterministic() && !expression->throwable() &&
        !expression->tree_pattern_bits().contains_pattern(TreePattern::PLAN_EXPRESSION);
}
Expr typed_null(const Expr &expression) {
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(expression->data_type()), expression->type_annotations()); }();
}
}
Expression::Ptr SimplifyConditionals::boolean_result(const Expr &condition, bool negate) const {
    Expr result = condition;
    if (condition->nullable()) {
        if (!equality_value()) throw std::logic_error("SimplifyConditionals requires native NULL-safe equality binding");
        const Expr truth = Literal::true_literal();
        auto comparison = equality_value()(condition, truth);
        if (!comparison || comparison->left() != condition || comparison->right() != truth ||
            !comparison->binding_matches_input()) {
            throw std::logic_error("SimplifyConditionals received invalid native NULL-safe equality binding");
        }
        result = std::move(comparison);
    }
    return negate ? [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, result); }() : result;
}
std::optional<Expression::Ptr> SimplifyConditionals::simplify(const Expr &expression) const {
    if (const auto *node = dynamic_cast<const If *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        const auto &condition = node->predicate();
        const auto &yes = node->true_value();
        const auto &no = node->false_value();
        if (boolean_literal(condition, true)) return yes;
        if (false_or_null(condition)) return no;
        if (boolean_literal(yes, true) && boolean_literal(no, false)) return boolean_result(condition, false);
        if (boolean_literal(yes, false) && boolean_literal(no, true)) return boolean_result(condition, true);
        if (discardable_condition(condition) && yes->semantic_equals(*no)) return yes;
        if (!condition->nullable()) {
            if (null_literal(yes) && boolean_literal(no, false)) return [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, condition, yes); }();
            if (null_literal(yes) && boolean_literal(no, true)) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Or>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, condition); }(), yes); }();
            if (boolean_literal(yes, false) && null_literal(no)) return [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, condition); }(), no); }();
            if (boolean_literal(yes, true) && null_literal(no)) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Or>::make(access, condition, no); }();
        }
        return {};
    }
    const auto *node = dynamic_cast<const CaseWhen *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (!node) return {};
    const auto &branches = node->branches();
    const auto &otherwise = node->else_value();
    if (branches.size() == 1 && otherwise) {
        if (boolean_literal(branches[0].second, true) && boolean_literal(otherwise, false))
            return boolean_result(branches[0].first, false);
        if (boolean_literal(branches[0].second, false) && boolean_literal(otherwise, true))
            return boolean_result(branches[0].first, true);
    }
    if (std::any_of(branches.begin(), branches.end(), [](const auto &branch) { return false_or_null(branch.first); })) {
        CaseWhen::Branches retained;
        for (const auto &branch : branches) if (!false_or_null(branch.first)) retained.push_back(branch);
        if (retained.empty()) return otherwise ? otherwise : typed_null(expression);
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<CaseWhen>::make(access, std::move(retained), otherwise); }();
    }
    if (!branches.empty() && boolean_literal(branches.front().first, true)) return branches.front().second;
    const auto definite = std::find_if(branches.begin(), branches.end(), [](const auto &branch) {
        return boolean_literal(branch.first, true);
    });
    if (definite != branches.end()) {
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<CaseWhen>::make(access, CaseWhen::Branches(branches.begin(), definite + 1)); }();
    }
    // Source getOrElse is lazy: do not ask for the merged type before a case needs it.
    const Expr else_value = otherwise ? otherwise : typed_null(expression);
    if (std::all_of(branches.begin(), branches.end(), [&](const auto &branch) {
            return branch.second->semantic_equals(*else_value);
        })) {
        size_t retained = branches.size();
        // Native CASE evaluates each retained condition before its value. Equal
        // outputs do not make a deterministic conversion error discardable.
        while (retained > 0 && discardable_condition(branches[retained - 1].first)) --retained;
        if (retained == 0) return else_value;
        CaseWhen::Branches prefix;
        for (size_t i = 0; i < retained; ++i) prefix.emplace_back(branches[i].first, else_value);
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<CaseWhen>::make(access, std::move(prefix),
            otherwise && !otherwise->semantic_equals(*typed_null(expression)) ? otherwise : Expr{}); }();
    }
    if (otherwise && otherwise->semantic_equals(*typed_null(expression)))
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<CaseWhen>::make(access, branches); }();
    return {};
}
LogicalPlan::Ptr SimplifyConditionals::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null conditional simplification plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::IF) || bits.contains_pattern(TreePattern::CASE_WHEN);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        return node->transform_expressions_up([&](const Expr &expression) { return simplify(expression); });
    });
}
} // namespace lemo::catalyst
