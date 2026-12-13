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
#include "lemo/catalyst/optimizer/simplify_casts.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
namespace lemo::catalyst {
namespace {
bool widening(const Cast &cast) { return cast.binding_matches_input() && cast.native_binding()->safe_numeric_widening; }
bool nullable_collection_relaxation(const Cast &cast) {
    const auto &from = cast.child()->type_annotations(), &to = cast.type_annotations();
    if (!from || !to || !from->contains_null() || !to->contains_null() || *from->contains_null() || !*to->contains_null()) return false;
    const auto id = cast.data_type().id();
    if (id != duckdb::LogicalTypeId::LIST && id != duckdb::LogicalTypeId::ARRAY && id != duckdb::LogicalTypeId::MAP) return false;
    if (from->children().size() != to->children().size()) return false;
    for (size_t i = 0; i < from->children().size(); ++i)
        if (!same_type_annotations(from->children()[i], to->children()[i])) return false;
    return true;
}
}
LogicalPlan::Ptr SimplifyCasts::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null SimplifyCasts plan");
    const auto has_cast = [](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::CAST); };
    const Expression::Rule simplify =
        [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            if (const auto *cast = dynamic_cast<const Cast *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
                if (!cast->binding_matches_input()) return {};
                if (cast->native_binding()->identity && cast->child()->data_type().EqualsIncludingCollation(cast->data_type()) &&
                    same_type_annotations(cast->child()->type_annotations(), cast->type_annotations())) return cast->child();
                if (const auto *inner = dynamic_cast<const Cast *>([&] { const auto planning_checked_borrow = cast->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) if (widening(*inner) && widening(*cast)) {
                    if (!bindings_value().is_safe_numeric_widening) throw std::logic_error("SimplifyCasts native widening qualification service is not configured");
                    if (!bindings_value().is_safe_numeric_widening(inner->child()->data_type(), cast->data_type())) return {};
                    if (!bindings_value().bind_cast) throw std::logic_error("SimplifyCasts native rebind service is not configured");
                    auto candidate = CurrentAccess::get().cast<const Cast>(cast->with_new_children({inner->child()}));
                    auto rebound = bindings_value().bind_cast(candidate);
                    if (!rebound || rebound->child() != candidate->child() || rebound->mode() != candidate->mode() ||
                        !rebound->data_type().EqualsIncludingCollation(candidate->data_type()) ||
                        !same_type_annotations(rebound->type_annotations(), candidate->type_annotations()) || !rebound->binding_matches_input())
                        throw std::logic_error("SimplifyCasts native binder returned an incompatible descriptor");
                    // A separately registered direct cast can differ from both original edges.
                    if (widening(*rebound)) return rebound;
                    return {};
                }
                if (cast->native_binding()->identity && cast->child()->data_type().EqualsIncludingCollation(cast->data_type()) && nullable_collection_relaxation(*cast)) return cast->child();
                return {};
            }
            if (const auto *check = dynamic_cast<const IsNotNull *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
                if (const auto *cast = dynamic_cast<const Cast *>([&] { const auto planning_checked_borrow = check->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
                    if (widening(*cast)) return [&] { auto access = CurrentAccess::get(); return NodeFactory<IsNotNull>::make(access, cast->child()); }();
            return {};
        };
    return plan->transform_with_pruning(has_cast, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        return node->map_expressions([&](const Expression::Ptr &original) {
            auto updated = original->transform_down_with_pruning(has_cast, rule_id(), simplify);
            // Native bindings can retain the original cast operand as part
            // of their type proof. Keep that expression if simplification
            // invalidates a binding in an enclosing operation.
            if (updated != original && original->resolved() && !updated->resolved()) return original;
            return updated;
        });
    });
}
} // namespace lemo::catalyst
