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

#include "lemo/execution/subquery_adaptive_broadcast_exec.hpp"
namespace lemo::execution {
namespace c = catalyst;
SubqueryAdaptiveBroadcastExec::GCArgs SubqueryAdaptiveBroadcastExec::prepare(PlanningOwnerAccess &access,
        std::string name, std::vector<int32_t> indices, bool only_in_broadcast,
        c::LogicalPlan::Ptr build_plan, Expressions keys, Ptr child) {
    if (!build_plan) throw std::invalid_argument("adaptive broadcast subquery requires its logical build plan");
    auto logical = access.member(build_plan);
    auto stored_keys = c::FieldCodec<Expressions>::store(access, keys);
    return {capture_origin(), prepare_children(access, {child}),
        {std::move(name), std::move(indices), only_in_broadcast, logical, std::move(stored_keys)}};
}
SubqueryAdaptiveBroadcastExec::SubqueryAdaptiveBroadcastExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
SparkPlan::Ptr SubqueryAdaptiveBroadcastExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("adaptive broadcast subquery requires one child");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<SubqueryAdaptiveBroadcastExec>::make(access, name(), indices(), only_in_broadcast(),
        build_plan(), build_keys(), children[0]);
}
SparkPlan::Ptr SubqueryAdaptiveBroadcastExec::copy_with_expressions(Expressions keys) const {
    if (keys.size() != build_keys().size()) throw std::invalid_argument("adaptive broadcast subquery key arity differs");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<SubqueryAdaptiveBroadcastExec>::make(access, name(), indices(), only_in_broadcast(),
        build_plan(), std::move(keys), child());
}
bool SubqueryAdaptiveBroadcastExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const SubqueryAdaptiveBroadcastExec &>(plan);
    if (name() != other.name() || indices() != other.indices() || only_in_broadcast() != other.only_in_broadcast() ||
            !build_plan()->fast_equals(*other.build_plan())) return false;
    auto left = build_keys(), right = other.build_keys();
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t SubqueryAdaptiveBroadcastExec::parameter_hash() const {
    size_t result = std::hash<std::string>{}(name());
    for (auto index : indices()) result = result * 31 + std::hash<int32_t>{}(index);
    result = result * 31 + size_t(only_in_broadcast());
    result = result * 31 + build_plan()->hash_code();
    for (auto key : build_keys()) result = result * 31 + key->hash_code();
    return result;
}
SparkPlan::Ptr SubqueryAdaptiveBroadcastExec::do_canonicalize() const {
    auto access = c::CurrentAccess::get();
    Expressions keys;
    for (auto key : build_keys()) keys.push_back(SparkPlan::normalize_expressions(key, child()->output()));
    return c::NodeFactory<SubqueryAdaptiveBroadcastExec>::make(access, "dpp", indices(), only_in_broadcast(),
        build_plan(), std::move(keys), child()->canonicalized());
}
std::string SubqueryAdaptiveBroadcastExec::arg_string(int32_t max_fields) const {
    std::string result = name() + ", [";
    for (size_t i = 0; i < indices().size(); ++i) { if (i) result += ", "; result += std::to_string(indices()[i]); }
    result += "], " + std::string(only_in_broadcast() ? "true" : "false") + ", " + build_plan()->simple_string(max_fields) + ", [";
    const auto keys = build_keys();
    for (size_t i = 0; i < keys.size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) { if (i) result += ", "; result += keys[i]->simple_string(max_fields); }
    return result + "]";
}
SparkPlan::JsonFields SubqueryAdaptiveBroadcastExec::json_fields() const {
    std::string index_json = "[", key_json = "[";
    for (size_t i = 0; i < indices().size(); ++i) { if (i) index_json += ','; index_json += std::to_string(indices()[i]); }
    const auto keys = build_keys();
    for (size_t i = 0; i < keys.size(); ++i) { if (i) key_json += ','; key_json += keys[i]->to_json(); }
    // buildPlan is @transient upstream: retain it in the planning graph, never
    // advertise it as a transport definition through this diagnostic JSON.
    return {{"name", quote_json(name())}, {"indices", index_json + ']'},
        {"onlyInBroadcast", only_in_broadcast() ? "true" : "false"}, {"buildKeys", key_json + ']'}};
}
PlanningRDD::Ptr SubqueryAdaptiveBroadcastExec::do_execute() const {
    throw std::logic_error("SubqueryAdaptiveBroadcastExec does not support RDD execution");
}
} // namespace lemo::execution
