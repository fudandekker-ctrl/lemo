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
#include "lemo/execution/in_subquery_exec.hpp"
namespace lemo::execution {
namespace c = catalyst;
InSubqueryExec::GCArgs InSubqueryExec::prepare(PlanningOwnerAccess &access, c::Expression::Ptr child,
        PlanPtr plan, c::ExprId id, InSubqueryRuntime::Ptr runtime, bool dynamic,
        SubqueryResultBroadcast::Ptr broadcast, CollectedSubqueryResult::Ptr result) {
    if (!plan) throw std::invalid_argument("InSubqueryExec requires an actual subquery plan");
    // Missing native runtime is representable for canonical/metadata use; any
    // operation that needs it rejects rather than fabricating an empty result.
    return {capture_origin(), prepare_children(access,{child}),
        {access.member(plan),id,dynamic,access.member(runtime),access.member(broadcast),access.member(result),{}}};
}
void InSubqueryExec::update_result() const {
    auto access = c::CurrentAccess::get();
    auto rows = plan()->execute_collect();
    if (!rows) throw std::logic_error("subquery collect provider returned no completed result");
    auto provider = runtime();
    if (!provider) throw std::logic_error("InSubqueryExec native values provider unavailable");
    auto result = provider->select_values(rows, child()->data_type(), plan()->output().size() > 1);
    if (!result) throw std::logic_error("subquery values provider returned no completed result");
    fields_.get<5>() = access.member(result);
    if (!is_dynamic_pruning()) {
        auto broadcast = provider->broadcast(result);
        if (!broadcast) throw std::logic_error("subquery broadcast provider returned no broadcast");
        fields_.get<4>() = access.member(broadcast);
    }
}
void InSubqueryExec::prepare_result() const {
    if (!values() && !result_broadcast()) throw std::logic_error("InSubqueryExec has not finished");
    if (!values() && result_broadcast()) {
        auto result = result_broadcast()->value();
        if (!result) throw std::logic_error("subquery broadcast returned no completed values");
        fields_.get<5>() = c::CurrentAccess::get().member(result);
    }
}
PlanningBorrow<const c::InSet> InSubqueryExec::prepared_in_set() const {
    prepare_result();
    auto access = c::CurrentAccess::get();
    if (!fields_.get<6>()) {
        auto provider = runtime();
        if (!provider) throw std::logic_error("InSubqueryExec native membership provider unavailable");
        auto inset = provider->make_in_set(child(),values());
        if (!inset || inset->child() != child()) throw std::logic_error("subquery membership provider changed actual child");
        fields_.get<6>() = access.member(inset);
    }
    return access.local(fields_.get<6>());
}
PlanningBorrow<const InSubqueryExec> InSubqueryExec::with_new_pruning_plan(PlanPtr plan) const {
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<InSubqueryExec>::make(access, child(), plan, expr_id(), runtime(), true);
}
PlanningBorrow<const c::PlanExpression<BaseSubqueryExec>> InSubqueryExec::with_new_plan(PlanPtr next) const {
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<InSubqueryExec>::make(access,child(),next,expr_id(),runtime(),is_dynamic_pruning(),result_broadcast(),values());
}
c::Expression::Ptr InSubqueryExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("InSubqueryExec requires one child");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<InSubqueryExec>::make(access,children[0],plan(),expr_id(),runtime(),is_dynamic_pruning(),result_broadcast(),values());
}
c::Expression::Ptr InSubqueryExec::compute_canonicalized() const {
    auto access = c::CurrentAccess::get();
    auto canonical_plan = access.cast<const BaseSubqueryExec>(plan()->canonicalized());
    if (!canonical_plan) throw std::logic_error("subquery canonicalization lost BaseSubqueryExec");
    return c::NodeFactory<InSubqueryExec>::make(access,child()->canonicalized(),canonical_plan,c::ExprId(0),runtime(),is_dynamic_pruning());
}
bool InSubqueryExec::same_parameters(const c::Expression &expression) const {
    const auto &other = static_cast<const InSubqueryExec &>(expression);
    return expr_id() == other.expr_id() && is_dynamic_pruning() == other.is_dynamic_pruning() &&
        plan()->fast_equals(*other.plan()) && values() == other.values() && result_broadcast() == other.result_broadcast();
}
size_t InSubqueryExec::parameter_hash() const {
    // Mutable Array/Broadcast fields upstream use reference identity. Avoid
    // deriving hash from their mutable presence; unequal states may collide.
    return (plan()->hash_code() * 31 + expr_id().hash_code()) * 31 + size_t(is_dynamic_pruning());
}
} // namespace lemo::execution
