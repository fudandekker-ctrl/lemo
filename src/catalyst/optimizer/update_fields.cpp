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
#include "cspark/catalyst/optimizer/update_fields.hpp"
#include <unordered_map>
namespace cspark::catalyst {
PlanningBorrow<const UpdateFields> OptimizeUpdateFields::prepare(const UpdateFields &original,
    Expression::Ptr input, UpdateFields::Operations ops) const {
    auto result = [&] { auto access = CurrentAccess::get(); return NodeFactory<UpdateFields>::make(access, std::move(input), std::move(ops)); }();
    if (!original.native_binding()) return result;
    if (!binder_value()) throw std::logic_error("OptimizeUpdateFields requires native binding service");
    auto bound = binder_value()(result);
    if (!bound || ![&] { const auto planning_range_0 = bound->children(); const auto planning_range_1 = result->children(); return std::equal(planning_range_0.begin(), planning_range_0.end(), planning_range_1.begin(), planning_range_1.end()); }() || !bound->binding_matches_input() ||
        !bound->data_type().EqualsIncludingCollation(original.data_type()) ||
        !same_type_annotations(bound->type_annotations(), original.type_annotations()))
        throw std::logic_error("UpdateFields binder changed the output contract");
    return bound;
}
std::optional<Expression::Ptr> OptimizeUpdateFields::optimize_update_fields(const Expression::Ptr &expression) const {
    const auto *update = dynamic_cast<const UpdateFields *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (!update) return {};
    bool all_with = !update->field_ops().empty();
    std::optional<bool> sensitive;
    std::vector<std::string> names;
    std::unordered_map<std::string, PlanningBorrow<const WithField>> last;
    for (const auto &op : update->field_ops()) {
        auto field = CurrentAccess::get().cast<const WithField>(op);
        if (!field || (sensitive && *sensitive != field->case_sensitive())) { all_with = false; break; }
        sensitive = field->case_sensitive();
        const auto key = field->normalized_name(field->name());
        if (!last.count(key)) names.push_back(key);
        last[key] = std::move(field);
    }
    // First occurrence determines position; last occurrence determines name,
    // value and frozen name-resolution mode. Do not evaluate discarded values.
    if (all_with && names.size() != update->field_ops().size()) {
        UpdateFields::Operations ops;
        for (const auto &name : names) ops.push_back(last.at(name));
        return prepare(*update, update->struct_expr(), std::move(ops));
    }
    if (const auto *inner = dynamic_cast<const UpdateFields *>([&] { const auto planning_checked_borrow = update->struct_expr(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        // Native struct extraction/NULL guards can still execute inner values
        // that an outer update replaces. Preserve their errors and evaluation.
        if (!inner->deterministic() || inner->throwable()) return {};
        auto ops = inner->field_ops();
        const auto field_ops = update->field_ops();
        ops.insert(ops.end(), field_ops.begin(), field_ops.end());
        return prepare(*update, inner->struct_expr(), std::move(ops));
    }
    return {};
}
LogicalPlan::Ptr OptimizeUpdateFields::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null OptimizeUpdateFields plan");
    return plan->resolve_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::UPDATE_FIELDS);
    }, rule_id(), [&](const Expression::Ptr &expression) { return optimize_update_fields(expression); });
}
LogicalPlan::Ptr ReplaceUpdateFieldsExpression::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ReplaceUpdateFieldsExpression plan");
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::UPDATE_FIELDS);
    }, unknown_rule_id, [](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (const auto *update = dynamic_cast<const UpdateFields *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return update->eval_expr();
        return {};
    });
}
} // namespace cspark::catalyst
