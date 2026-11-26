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
#include "lemo/catalyst/optimizer/push_foldable_into_branches.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/math_expressions.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <algorithm>
#include "lemo/catalyst/expressions/regexp_expressions.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/expressions/foldable_branch_source_roles.hpp"

namespace lemo::catalyst {
namespace {
using Expr = Expression::Ptr;
bool supported_unary_expression(const UnaryExpression &expression) {
    return dynamic_cast<const IsNull *>(&expression) || dynamic_cast<const IsNotNull *>(&expression) ||
        dynamic_cast<const UnaryMathExpression *>(&expression) || dynamic_cast<const Abs *>(&expression) ||
        dynamic_cast<const Bin *>(&expression) || dynamic_cast<const Factorial *>(&expression) ||
        dynamic_cast<const Hex *>(&expression) || dynamic_cast<const String2StringExpression<UnaryExpression> *>(&expression) ||
        dynamic_cast<const Ascii *>(&expression) || dynamic_cast<const BitLength *>(&expression) ||
        dynamic_cast<const Chr *>(&expression) || dynamic_cast<const Length *>(&expression) ||
        dynamic_cast<const Cast *>(&expression) || dynamic_cast<const ExtractValue *>(&expression) ||
        dynamic_cast<const Base64 *>(&expression) || dynamic_cast<const TryEval *>(&expression) ||
        dynamic_cast<const GetDateField *>(&expression) || dynamic_cast<const LastDay *>(&expression) ||
        dynamic_cast<const ExtractIntervalPart *>(&expression) || dynamic_cast<const ArraySetLike *>(&expression);
}
bool at_most_one_unfoldable(const If &branch) {
    return branch.true_value()->foldable() || branch.false_value()->foldable();
}
bool at_most_one_unfoldable(const CaseWhen &branch) {
    size_t count = branch.else_value() && !branch.else_value()->foldable() ? 1 : 0;
    for (const auto &item : branch.branches()) if (!item.second->foldable() && ++count >= 2) return false;
    return count < 2;
}
// Moving a foldable operand across CASE selection must not suppress an error
// or change a volatile evaluation. Foldability alone is not that proof.
bool safe_to_move(const Expr &expression) {
    return expression->deterministic() && !expression->throwable();
}
bool safe_to_evaluate_early(const If &branch) {
    return safe_to_move(branch.predicate());
}
bool safe_to_evaluate_early(const CaseWhen &branch) {
    const auto branches = branch.branches();
    return std::all_of(branches.begin(), branches.end(),
        [](const auto &item) { return safe_to_move(item.first); });
}
using Push = std::function<Expr(const Expr &)>;
Expr push_if(const If &branch, const Push &push) {
    return branch.with_new_children({branch.predicate(),push(branch.true_value()),push(branch.false_value())});
}
Expr push_case(const CaseWhen &branch, const Push &push) {
    CaseWhen::Branches branches;
    for (const auto &item : branch.branches()) branches.emplace_back(item.first,push(item.second));
    auto fallback = branch.else_value();
    if (!fallback) fallback = [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(branch.data_type()),branch.type_annotations()); }();
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<CaseWhen>::make(access, std::move(branches),push(fallback)); }();
}
std::optional<Expr> rewrite(const Expr &expression) {
    // Moving an operation into CASE changes which native inputs it evaluates.
    // Retain the original whenever the bound definition cannot prove that
    // this change preserves errors and volatile evaluation.
    if (!expression->resolved() || !expression->deterministic() || expression->throwable()) return {};
    if (const auto *unary = dynamic_cast<const UnaryExpression *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        unary && supported_unary_expression(*unary)) {
        const auto push = [&](const Expr &value) { return expression->with_new_children({value}); };
        if (const auto *branch = dynamic_cast<const If *>([&] { const auto planning_checked_borrow = unary->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); branch && at_most_one_unfoldable(*branch))
            return push_if(*branch,push);
        if (const auto *branch = dynamic_cast<const CaseWhen *>([&] { const auto planning_checked_borrow = unary->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); branch && at_most_one_unfoldable(*branch))
            return push_case(*branch,push);
    }
    const auto binary = SupportedBinaryExpr::unapply(expression);
    if (!binary) return {};
    // DEFAULT_NULL_HANDLING can skip the entire right conditional after a
    // constant NULL left operand. Only its conditions move ahead of that
    // operand; branch values stay under the operation's native NULL handling.
    const auto push_left = [&](const Expr &value) { return expression->with_new_children({value,binary->right}); };
    const auto push_right = [&](const Expr &value) { return expression->with_new_children({binary->left,value}); };
    if (const auto *branch = dynamic_cast<const If *>([&] { const auto planning_checked_borrow = binary->left; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        branch && binary->right->foldable() && safe_to_move(binary->right) && at_most_one_unfoldable(*branch)) return push_if(*branch,push_left);
    if (const auto *branch = dynamic_cast<const If *>([&] { const auto planning_checked_borrow = binary->right; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        branch && binary->left->foldable() && safe_to_move(binary->left) &&
        safe_to_evaluate_early(*branch) && at_most_one_unfoldable(*branch)) return push_if(*branch,push_right);
    if (const auto *branch = dynamic_cast<const CaseWhen *>([&] { const auto planning_checked_borrow = binary->left; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        branch && binary->right->foldable() && safe_to_move(binary->right) && at_most_one_unfoldable(*branch)) return push_case(*branch,push_left);
    if (const auto *branch = dynamic_cast<const CaseWhen *>([&] { const auto planning_checked_borrow = binary->right; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        branch && binary->left->foldable() && safe_to_move(binary->left) &&
        safe_to_evaluate_early(*branch) && at_most_one_unfoldable(*branch)) return push_case(*branch,push_right);
    return {};
}
}
std::optional<SupportedBinaryExpr::Match> SupportedBinaryExpr::unapply(const Expression::Ptr &expression) {
    if (!expression) return {};
    if (dynamic_cast<const BinaryComparison *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const StringPredicate *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
        dynamic_cast<const BinaryArithmetic *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const BinaryMathExpression *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
        dynamic_cast<const RoundBase *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
        CurrentAccess::get().cast<const StringRegexExpression>(expression) || CurrentAccess::get().cast<const DateAdd>(expression) ||
        CurrentAccess::get().cast<const DateSub>(expression) ||
        dynamic_cast<const AddMonths *>(&*expression) || dynamic_cast<const DateAddInterval *>(&*expression) ||
        dynamic_cast<const DateDiff *>(&*expression) || dynamic_cast<const DateAddYMInterval *>(&*expression) ||
        dynamic_cast<const TimestampAddYMInterval *>(&*expression) || dynamic_cast<const TimeAdd *>(&*expression) ||
        dynamic_cast<const FindInSet *>(&*expression)) {
        const auto children = expression->children();
        if (children.size() != 2) throw std::logic_error("source binary branch expression requires exactly two children");
        return Match{expression,children[0],children[1]};
    }
    if (const auto predicate = dynamic_cast<const BinaryPredicate *>(&*expression)) {
        const auto arguments = predicate->arguments();
        const auto children = expression->children();
        if (arguments.size() != 2 || children.size() != 2 ||
                arguments[0] != children[0] || arguments[1] != children[1])
            throw std::logic_error("source BinaryPredicate requires the same ordered two arguments and children");
        return Match{expression, arguments.front(), arguments.back()};
    }
    // Source identities are complete above; native producers/kernels for the
    // abstract roles remain an explicit adaptation gap, not completed algorithms.
    return {};
}
LogicalPlan::Ptr PushFoldableIntoBranches::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null PushFoldableIntoBranches plan");
    const auto relevant = [](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::IF) || bits.contains_pattern(TreePattern::CASE_WHEN);
    };
    return plan->transform_with_pruning(relevant,rule_id(),[&](const Ptr &node) -> std::optional<Ptr> {
        return node->transform_expressions_up_with_pruning(relevant,rule_id(),[](const Expr &before) -> std::optional<Expr> {
            const auto result = rewrite(before);
            if (!result) return {};
            if (!(*result)->resolved() || !(*result)->data_type().EqualsIncludingCollation(before->data_type()) ||
                !same_type_annotations((*result)->type_annotations(), before->type_annotations())) return {};
            return result;
        });
    });
}
} // namespace lemo::catalyst
