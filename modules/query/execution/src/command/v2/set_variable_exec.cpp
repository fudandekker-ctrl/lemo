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
// Spark 4.0.1 command/v2/SetVariableExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/command/v2/set_variable_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
namespace lemo::execution::command::v2 {
SetVariableExec::GCArgs SetVariableExec::prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session, Variables variables, Ptr query) {
    StoredVariables stored;
    for (auto variable : variables) {
        if (!variable) throw std::invalid_argument("null SetVariableExec target");
        stored.push_back(access.member(variable));
    }
    return {capture_origin(), prepare_children(access, {query}), prepare_session(access, session), std::move(stored)};
}
std::string SetVariableExec::arg_string(int32_t fields) const {
    std::string result = "[";
    const auto values = variables();
    for (size_t i = 0; i < std::min(lemo::catalyst::diagnostic_field_count(fields), values.size()); ++i) { if (i) result += ','; result += values[i]->sql(); }
    return result + ']';
}
SparkPlan::JsonFields SetVariableExec::json_fields() const {
    std::string result = "[";
    for (auto variable : variables()) { if (result.size() > 1) result += ','; result += variable->to_json(); }
    return {{"variables", result + ']'}};
}
SparkPlan::Ptr SetVariableExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("SetVariableExec requires one query");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<SetVariableExec>::make(access, session(), variables(), children[0]);
}
SparkPlan::Ptr SetVariableExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto values = rewrite.rewrite(variables());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<SetVariableExec>::make(access, session(), values, query());
}
bool SetVariableExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const SetVariableExec &>(plan);
    const auto ours = variables(), theirs = other.variables();
    if (ours.size() != theirs.size()) return false;
    for (size_t i = 0; i < ours.size(); ++i) if (!ours[i]->fast_equals(*theirs[i])) return false;
    return true;
}
size_t SetVariableExec::parameter_hash() const {
    size_t hash = variables().size();
    for (auto variable : variables()) hash = hash * 31U + variable->hash_code();
    return hash;
}
CollectedPlanResult::Ptr SetVariableExec::run() const {
    throw std::logic_error("SetVariableExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::command::v2
