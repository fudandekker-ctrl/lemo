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
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/conditional_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/math_expressions.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include <limits>

namespace lemo::catalyst {
bool ConstantFolding::has_no_side_effect(const Expression::Ptr &expression) {
    if (dynamic_cast<const Attribute *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return true;
    if (const auto *cast = dynamic_cast<const Cast *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        // Native CAST does not share Spark's !ansiEnabled => nonthrowing rule.
        return cast->binding_matches_input() && !cast->native_binding()->can_throw &&
            cast->deterministic() && has_no_side_effect(cast->child());
    }
    if (dynamic_cast<const NoThrow *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && expression->deterministic()) {
        return std::all_of(expression->children().begin(), expression->children().end(), has_no_side_effect);
    }
    return false;
}
Expression::Ptr ConstantFolding::try_fold(const Expression::Ptr &expression, bool conditional) const {
    if (!evaluator_value()) throw std::logic_error("ConstantFolding requires native constant evaluation");
    const auto outcome = evaluator_value()(expression->fresh_copy_if_contains_stateful_expression());
    if (const auto error = outcome.error()) {
        if (!conditional) std::rethrow_exception(error);
        expression->set_tag_value(FAILED_TO_EVALUATE, std::monostate{});
        return expression;
    }
    const auto *value = outcome.value();
    if (!value) return expression; // Native capability gate, without a failed-evaluation tag.
    if (!value->type().EqualsIncludingCollation(expression->data_type()))
        throw std::logic_error("ConstantFolding native result type differs from expression");
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, *value, expression->type_annotations()); }();
}
Expression::Ptr ConstantFolding::constant_folding(const Expression::Ptr &expression, bool conditional) const {
    const auto frame=CurrentAccess::get().cast<const SpecifiedWindowFrame>(expression);
    if (frame && (frame->native_range_semantics() || frame->native_rows_allow_empty()) &&
        (frame->native_frame_direction(true)!=NativeFrameDirection::Infer ||
         frame->native_frame_direction(false)!=NativeFrameDirection::Infer))
        return expression; // Explicit native controls initialize in their Window.
    // Preserve the source case order. A nonfoldable conditional marks *all*
    // children conditional, including its predicate, and is not retried here.
    if (dynamic_cast<const ConditionalExpression *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !expression->foldable()) {
        return expression->map_children([&](const auto &child) { return constant_folding(child, true); });
    }
    if (dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return expression;
    if (const auto *size = dynamic_cast<const Size *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        const auto &constructor = size->child();
        const auto *array = dynamic_cast<const CreateArray *>([&] { const auto planning_checked_borrow = constructor; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        const auto *map = dynamic_cast<const CreateMap *>([&] { const auto planning_checked_borrow = constructor; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        // Native map() validates NULL/duplicate keys. Source structural length
        // alone cannot prove its execution is removable.
        if ((array || map) && dynamic_cast<const NoThrow *>([&] { const auto planning_checked_borrow = constructor; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) &&
            std::all_of(constructor->children().begin(), constructor->children().end(), has_no_side_effect)) {
            const size_t length = constructor->children().size() / (map ? 2 : 1);
            if (length > static_cast<size_t>(std::numeric_limits<int32_t>::max()))
                throw std::overflow_error("collection length exceeds Size INTEGER result");
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(static_cast<int32_t>(length))); }();
        }
    }
    if (expression->get_tag_value(FAILED_TO_EVALUATE)) return expression;
    if (expression->foldable()) return try_fold(expression, conditional);
    if (const auto *subquery = dynamic_cast<const ScalarSubquery *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        if (prevent_count_bug_folding_value() && subquery->may_have_count_bug().value_or(false)) return expression;
        const auto rows = subquery->plan()->max_rows();
        if (rows && *rows == 0) return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access,
            duckdb::Value(subquery->data_type()), subquery->type_annotations()); }();
    }
    if (const auto math = CurrentAccess::get().cast<const BinaryMathExpression>(expression);
            math && math->binding_matches_input() && math->natural_log()) {
        // The native ln binding authenticates the EulerNumber left-node
        // identity. Preserve that analyzed marker rather than changing the
        // frozen ln kernel into a general log(base, value) after folding E.
        auto rewritten = math->with_new_children({math->left(), constant_folding(math->right(), conditional)});
        return rewritten->foldable() ? try_fold(rewritten, conditional) : rewritten;
    }
    auto rewritten = expression->map_children([&](const auto &child) { return constant_folding(child, conditional); });
    auto access = CurrentAccess::get();
    const auto previous = access.cast<const BinaryArithmetic>(expression);
    const auto arithmetic = access.cast<const BinaryArithmetic>(rewritten);
    if (previous && previous->binding_matches_input() && arithmetic && !arithmetic->binding_matches_input()) {
        const auto bind = binary_binder();
        if (!bind || !arithmetic->children_resolved()) return expression;
        const auto rebound = bind(arithmetic);
        if (!rebound || !rebound->resolved() ||
                rebound->function()->input_types() != previous->function()->input_types() ||
                !rebound->data_type().EqualsIncludingCollation(previous->data_type()) ||
                !same_type_annotations(rebound->type_annotations(), previous->type_annotations()))
            return expression;
        rewritten = rebound;
    }
    return rewritten->foldable() ? try_fold(rewritten, conditional) : rewritten;
}
LogicalPlan::Ptr ConstantFolding::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null constant folding plan");
    return plan->transform_with_pruning([](const TreePatternBits &) { return true; }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        return node->map_expressions([&](const auto &expression) { return constant_folding(expression); });
    });
}
} // namespace lemo::catalyst
