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
// Spark 4.0.1 command/v2/DropVariableExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/command/v2/drop_variable_exec.hpp"
namespace lemo::execution::command::v2 {
DropVariableExec::GCArgs DropVariableExec::prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session, std::string name, bool if_exists) {
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session), {std::move(name), if_exists}};
}
SparkPlan::Ptr DropVariableExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("DropVariableExec is a physical leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<DropVariableExec>::make(access, session(), name(), if_exists());
}
SparkPlan::Ptr DropVariableExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("DropVariableExec has no expression fields");
    return copy_with_children({});
}
bool DropVariableExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const DropVariableExec &>(plan);
    return name() == other.name() && if_exists() == other.if_exists();
}
size_t DropVariableExec::parameter_hash() const { return std::hash<std::string>{}(name()) * 31U + size_t(if_exists()); }
CollectedPlanResult::Ptr DropVariableExec::run() const {
    throw std::logic_error("DropVariableExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::command::v2
