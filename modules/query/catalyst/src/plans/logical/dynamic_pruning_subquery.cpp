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
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
namespace lemo::catalyst {
DynamicPruningSubquery::GCArgs DynamicPruningSubquery::prepare(PlanningOwnerAccess &access, Ptr key, PlanPtr plan,
        Expressions keys, std::vector<int32_t> indices, bool broadcast, ExprId id, std::shared_ptr<const HintInfo> hint) {
    return prepare(access, key, plan, std::move(keys), std::move(indices), broadcast, id, seal_hint(std::move(hint)));
}
DynamicPruningSubquery::GCArgs DynamicPruningSubquery::prepare(PlanningOwnerAccess &access, Ptr key, PlanPtr plan,
        Expressions keys, std::vector<int32_t> indices, bool broadcast, ExprId id, PreparedHint hint) {
    return {prepare_base(access, plan, {key}, id, {}, std::move(hint)),
        {FieldCodec<Expressions>::store(access, std::move(keys)), std::move(indices), broadcast}};
}
bool DynamicPruningSubquery::resolved() const {
    std::call_once(resolved_once_, [&] {
        const auto keys = build_keys(); const auto &indices = broadcast_key_indices();
        if (!child()->resolved() || !plan()->resolved() || keys.empty()) return;
        for (const auto &key : keys)
            if (!key->resolved() || !key->references().subset_of(plan()->output_set())) return;
        for (auto index : indices) if (index < 0 || size_t(index) >= keys.size()) return;
        resolved_ = indices.size() == 1 && child()->data_type() == keys[size_t(indices[0])]->data_type();
    });
    return resolved_;
}
execution::PlanningBorrow<const PlanExpression<LogicalPlan>> DynamicPruningSubquery::with_new_plan(PlanPtr next) const {
    auto access = CurrentAccess::get();
    return NodeFactory<DynamicPruningSubquery>::make(access, child(), next, build_keys(), broadcast_key_indices(),
        only_in_broadcast(), expr_id(), owned_hint());
}
execution::PlanningBorrow<const SubqueryExpression<LogicalPlan>> DynamicPruningSubquery::with_new_outer_attrs(Expressions next) const {
    if (next.size() != 1 || !next[0] || !next[0]->semantic_equals(*child()))
        throw CatalystInternalError("DynamicPruningSubquery outer attributes must match its pruning key", origin());
    auto access = CurrentAccess::get();
    return NodeFactory<DynamicPruningSubquery>::make(access, child(), plan(), build_keys(), broadcast_key_indices(),
        only_in_broadcast(), expr_id(), owned_hint());
}
execution::PlanningBorrow<const SubqueryExpression<LogicalPlan>> DynamicPruningSubquery::with_new_hint(std::shared_ptr<const HintInfo> next) const {
    auto access = CurrentAccess::get();
    return NodeFactory<DynamicPruningSubquery>::make(access, child(), plan(), build_keys(), broadcast_key_indices(),
        only_in_broadcast(), expr_id(), std::move(next));
}
Expression::Ptr DynamicPruningSubquery::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("DynamicPruningSubquery child arity");
    auto access = CurrentAccess::get();
    return NodeFactory<DynamicPruningSubquery>::make(access, children[0], plan(), build_keys(), broadcast_key_indices(),
        only_in_broadcast(), expr_id(), owned_hint());
}
Expression::Ptr DynamicPruningSubquery::compute_canonicalized() const {
    auto access = CurrentAccess::get(); Expressions keys;
    for (const auto &key : build_keys()) keys.push_back(key->canonicalized());
    return NodeFactory<DynamicPruningSubquery>::make(access, child()->canonicalized(), plan()->canonicalized(), std::move(keys),
        broadcast_key_indices(), only_in_broadcast(), ExprId(0), owned_hint());
}
bool DynamicPruningSubquery::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const DynamicPruningSubquery &>(expression);
    if (expr_id() != other.expr_id() || only_in_broadcast() != other.only_in_broadcast() ||
        broadcast_key_indices() != other.broadcast_key_indices() || !plan()->fast_equals(*other.plan()) ||
        bool(hint()) != bool(other.hint()) || (hint() && *hint() != *other.hint())) return false;
    const auto left = build_keys(), right = other.build_keys();
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t DynamicPruningSubquery::parameter_hash() const {
    size_t hash = expr_id().hash_code();
    const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
    add(plan()->hash_code()); add(only_in_broadcast());
    for (auto index : broadcast_key_indices()) add(std::hash<int32_t>{}(index));
    for (const auto &key : build_keys()) add(key->hash_code());
    if (hint()) add(std::hash<std::string>{}(hint()->to_string()));
    return hash;
}
std::string DynamicPruningSubquery::arg_string(int32_t fields) const {
    return "dynamicpruning#" + std::to_string(expr_id().id) + " " + child()->simple_string(fields);
}
} // namespace lemo::catalyst
