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

#include "lemo/execution/subquery_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
namespace lemo::execution {
namespace c = catalyst;
void CollectedSubqueryExec::do_prepare() const {
    rdd_backend()->prepare_subquery(local_self<CollectedSubqueryExec>());
}
PlanningRDD::Ptr CollectedSubqueryExec::do_execute() const {
    throw std::logic_error("collected subquery is only executable through execute_collect");
}
CollectedSubqueryResult::Ptr CollectedSubqueryExec::execute_collect() const {
    if (is_canonicalized_plan()) throw c::CatalystInternalError("A canonicalized plan is not supposed to be executed.", origin());
    prepare();
    auto access = c::CurrentAccess::get();
    if (!result_) {
        auto result = rdd_backend()->collect_subquery_ready(local_self<CollectedSubqueryExec>());
        if (!result) throw std::logic_error("subquery backend returned no completed collection");
        const auto attrs = output();
        if (result->types().size() != attrs.size()) throw std::logic_error("subquery result column count differs");
        for (size_t i = 0; i < attrs.size(); ++i)
            if (!result->types()[i].EqualsIncludingCollation(attrs[i]->data_type())) throw std::logic_error("subquery result type differs");
        if (auto limit = max_num_rows(); limit && result->row_count() > uint64_t(*limit))
            throw std::logic_error("subquery backend exceeded requested row limit");
        result_ = access.member(result);
    }
    return access.local(result_);
}
SubqueryExec::GCArgs SubqueryExec::prepare(PlanningOwnerAccess &access, std::string name, Ptr child, std::optional<int32_t> limit) {
    if (limit && *limit < 0) throw std::invalid_argument("negative subquery row limit");
    return {capture_origin(), prepare_children(access, {child}), {std::move(name), limit}};
}
PlanningBorrow<const SubqueryExec> SubqueryExec::create_for_scalar_subquery(PlanningOwnerAccess &access,
        std::string name, Ptr child) {
    // basicPhysicalOperators.scala:891-895: retain a second row as the
    // cardinality-error witness without collecting an unbounded result.
    return c::NodeFactory<SubqueryExec>::make(access, std::move(name), child, 2);
}
// Spark basicPhysicalOperators.scala:872-878: these actions are unsupported
// even for zero rows. Do not enter SparkPlan's backend or execute/prepare path.
CollectedPlanResult::Ptr SubqueryExec::execute_take(int32_t) const {
    throw c::CatalystInternalError("SubqueryExec.executeTake should never be called", origin());
}
CollectedPlanResult::Ptr SubqueryExec::execute_tail(int32_t) const {
    throw c::CatalystInternalError("SubqueryExec.executeTail should never be called", origin());
}
SparkPlan::Ptr SubqueryExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("SubqueryExec child arity");
    auto access = c::CurrentAccess::get(); return c::NodeFactory<SubqueryExec>::make(access, name(), children[0], max_num_rows());
}
SparkPlan::Ptr SubqueryExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("SubqueryExec has no expression arguments");
    return copy_with_children({child()});
}
SparkPlan::Ptr SubqueryExec::do_canonicalize() const {
    auto access = c::CurrentAccess::get(); return c::NodeFactory<SubqueryExec>::make(access, "Subquery", child()->canonicalized(), max_num_rows());
}
bool SubqueryExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const SubqueryExec &>(plan); return name() == other.name() && max_num_rows() == other.max_num_rows();
}
size_t SubqueryExec::parameter_hash() const { return std::hash<std::string>{}(name()) * 31U + max_num_rows().value_or(-1); }
SubqueryBroadcastExec::GCArgs SubqueryBroadcastExec::prepare(PlanningOwnerAccess &access, std::string name,
        std::vector<int32_t> indices, Expressions keys, Ptr child) {
    for (auto key : keys) if (!key) throw std::invalid_argument("null broadcast subquery key");
    for (auto index : indices) if (index < 0 || size_t(index) >= keys.size()) throw std::invalid_argument("broadcast subquery key index out of range");
    return {capture_origin(), prepare_children(access, {child}),
        {std::move(name), std::move(indices), c::FieldCodec<Expressions>::store(access, keys)}};
}
SparkPlan::Attributes SubqueryBroadcastExec::output() const {
    auto access = c::CurrentAccess::get(); Attributes result; const auto keys = build_keys();
    for (auto index : indices()) {
        const auto key = keys[index]; auto named = access.cast<const c::NamedExpression>(key);
        if (!named) if (auto cast = access.cast<const c::Cast>(key)) named = access.cast<const c::NamedExpression>(cast->child());
        result.push_back(c::NodeFactory<c::AttributeReference>::make(access, named ? named->name() : "key_" + std::to_string(index), key->data_type(), key->nullable()));
    }
    return result;
}
SparkPlan::Ptr SubqueryBroadcastExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("SubqueryBroadcastExec child arity");
    auto access = c::CurrentAccess::get(); return c::NodeFactory<SubqueryBroadcastExec>::make(access, name(), indices(), build_keys(), children[0]);
}
SparkPlan::Ptr SubqueryBroadcastExec::copy_with_expressions(Expressions keys) const {
    if (keys.size() != build_keys().size()) throw std::invalid_argument("SubqueryBroadcastExec key arity");
    auto access = c::CurrentAccess::get(); return c::NodeFactory<SubqueryBroadcastExec>::make(access, name(), indices(), keys, child());
}
SparkPlan::Ptr SubqueryBroadcastExec::do_canonicalize() const {
    auto access = c::CurrentAccess::get(); Expressions keys;
    for (auto key : build_keys()) keys.push_back(SparkPlan::normalize_expressions(key, child()->output()));
    return c::NodeFactory<SubqueryBroadcastExec>::make(access, "dpp", indices(), keys, child()->canonicalized());
}
bool SubqueryBroadcastExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const SubqueryBroadcastExec &>(plan);
    if (name() != other.name() || indices() != other.indices()) return false;
    const auto left = build_keys(), right = other.build_keys(); if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t SubqueryBroadcastExec::parameter_hash() const {
    size_t hash = std::hash<std::string>{}(name());
    for (auto index : indices()) hash = hash * 31U + index;
    for (auto key : build_keys()) hash = hash * 31U + key->hash_code();
    return hash;
}
} // namespace lemo::execution
