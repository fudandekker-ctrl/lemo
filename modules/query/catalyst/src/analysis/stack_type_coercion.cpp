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
#include "lemo/catalyst/analysis/stack_type_coercion.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
namespace lemo::catalyst {
Expression::Ptr StackTypeCoercion::apply(const Expression::Ptr &expression) const {
    auto stack = CurrentAccess::get().cast<const Stack>(expression);
    if (!expression) throw std::invalid_argument("null StackTypeCoercion expression");
    if (!stack || !stack->has_foldable_num_rows()) return expression;
    auto prepared = stack;
    const auto original_children = stack->children();
    Expression::Children children(original_children.begin(), original_children.end());
    for (size_t i = 1; i < children.size(); ++i) {
        const auto *literal = dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = children[i]; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!literal || !literal->value().IsNull() || literal->data_type() != duckdb::LogicalType::SQLNULL) continue;
        // Source Stack.numRows is lazy. No binding (or value evaluation) occurs
        // until findDataType is actually needed for this exact NULL pattern.
        if (!prepared->binding_matches_input()) {
            prepared = bind_num_rows(stack);
            if (!prepared->binding_matches_input())
                throw UnsupportedAnalysisPath("StackTypeCoercion native row-count binding unavailable");
        }
        // Existing native schema APIs require positive rows. The invalid-row
        // single-helper diagnostic domain remains explicitly unqualified.
        if (prepared->num_rows() < 1) throw UnsupportedAnalysisPath("StackTypeCoercion invalid-row NULL diagnostic domain is not qualified");
        const auto type = prepared->find_data_type(i);
        if (!type.native_type.IsComplete()) throw std::logic_error("Stack findDataType returned incomplete type");
        children[i] = [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(type.native_type), type.annotations); }();
    }
    return prepared->with_new_children(std::move(children));
}
PlanningBorrow<const Stack> StackTypeCoercion::bind_num_rows(const PlanningBorrow<const Stack> &stack) const {
    if (!stack || !stack->children_resolved() || stack->children().size() <= 1 ||
            !stack->has_foldable_num_rows() || stack->binding_matches_input() || !binder_value()) return stack;
    auto prepared = binder_value()(stack);
    if (!prepared || !prepared->binding_matches_input() || prepared->children().size() != stack->children().size())
        throw std::logic_error("native Stack binder returned an incompatible descriptor");
    for (size_t i = 0; i < stack->children().size(); ++i)
        if (!prepared->children()[i]->fast_equals(*stack->children()[i]))
            throw std::logic_error("native Stack binder changed source children");
    return prepared;
}
Expression::Rule StackCoercion::transform() const {
    return [helper = helper()](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (dynamic_cast<const Stack *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !expression->children_resolved()) return {};
        auto result = helper->apply(expression);
        // NULL coercion preserves its source lazy behavior above. Even without
        // a NULL literal, resolved Stack/schema checks need the native row fact.
        if (auto stack = CurrentAccess::get().cast<const Stack>(result))
            result = helper->bind_num_rows(stack);
        return result == expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
} // namespace lemo::catalyst
