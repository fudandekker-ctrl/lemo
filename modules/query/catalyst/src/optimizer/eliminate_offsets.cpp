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
#include "lemo/catalyst/optimizer/eliminate_offsets.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"

namespace lemo::catalyst {
int32_t EliminateOffsets::evaluate_integer(const Expression::Ptr &expression) const {
    if (!options_value().evaluate)
        throw UnsupportedOptimizerPath("EliminateOffsets requires native constant evaluation");
    const auto result = options_value().evaluate(expression);
    if (result.error()) std::rethrow_exception(result.error());
    const auto *value = result.value();
    if (!value)
        throw UnsupportedOptimizerPath("EliminateOffsets foldable expression lacks native evaluation qualification");
    if (value->type() != duckdb::LogicalType::INTEGER || value->IsNull())
        throw UnsupportedOptimizerPath("EliminateOffsets requires a non-NULL native INTEGER offset");
    return value->GetValue<int32_t>();
}
LogicalPlan::Ptr EliminateOffsets::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("EliminateOffsets: null plan");
    // Optimizer.scala:2157-2167 uses ordinary top-down transform, without a
    // pattern predicate or RuleId cache. Keep the original lazy case order.
    return plan->transform([&](const Ptr &node) -> std::optional<Ptr> {
        const auto *offset = dynamic_cast<const Offset *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!offset) return {};
        const auto &expression = offset->offset_expr();
        const auto native_child = CurrentAccess::get().cast<const Offset>(offset->child());
        if (expression->data_type() == duckdb::LogicalType::BIGINT ||
                (native_child && native_child->offset_expr()->data_type() == duckdb::LogicalType::BIGINT)) return {};
        if (expression->foldable() && evaluate_integer(expression) == 0) return offset->child();
        if (expression->foldable()) {
            const auto bound = offset->child()->max_rows();
            if (bound && *bound <= evaluate_integer(expression))
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<LocalRelation>::make(access, offset->child()->output(), nullptr,
                    offset->child()->is_streaming()); }();
        }
        const auto *inner = dynamic_cast<const Offset *>([&] { const auto planning_checked_borrow = offset->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!inner || inner->offset_expr()->data_type() == duckdb::LogicalType::BIGINT) return {};
        if (!options_value().bind_add)
            throw UnsupportedOptimizerPath("EliminateOffsets requires native Add binding");
        const auto description = [&] { auto access = CurrentAccess::get(); return NodeFactory<Add>::make(access, expression, inner->offset_expr(), options_value().arithmetic_mode); }();
        const auto add = options_value().bind_add(description);
        if (!add || !add->binding_matches_input() || add->left() != expression || add->right() != inner->offset_expr() ||
                add->eval_mode() != options_value().arithmetic_mode || add->data_type() != duckdb::LogicalType::INTEGER)
            throw UnsupportedOptimizerPath("EliminateOffsets requires original INTEGER Add operands/mode and valid native binding");
        // Existing node copies preserve the query snapshot and tags. Changing
        // the child invalidates its old child-dependent ordering proof.
        auto result = node->with_new_children({inner->child()});
        return result->map_expressions([&](const Expression::Ptr &) -> Expression::Ptr { return add; });
    });
}
} // namespace lemo::catalyst
