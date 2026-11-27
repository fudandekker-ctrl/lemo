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
// Spark 4.0.1 command/v2/CreateVariableExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/command/v2/create_variable_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
namespace lemo::execution::command::v2 {
CreateVariableExec::GCArgs CreateVariableExec::prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
        PlanningBorrow<const catalyst::ResolvedIdentifier> identifier, PlanningBorrow<const catalyst::DefaultValueExpression> expression, bool replace) {
    if (!identifier || !expression) throw std::invalid_argument("CreateVariableExec requires its resolved identifier and default expression");
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {access.member(identifier), access.member(expression), replace}};
}
SparkPlan::Ptr CreateVariableExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("CreateVariableExec is a physical leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<CreateVariableExec>::make(access, session(), resolved_identifier(), default_expr(), replace());
}
SparkPlan::Ptr CreateVariableExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto expression = rewrite.rewrite(default_expr());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<CreateVariableExec>::make(access, session(), resolved_identifier(), expression, replace());
}
bool CreateVariableExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const CreateVariableExec &>(plan);
    return replace() == other.replace() && resolved_identifier()->fast_equals(*other.resolved_identifier()) && default_expr()->fast_equals(*other.default_expr());
}
size_t CreateVariableExec::parameter_hash() const {
    return (resolved_identifier()->hash_code() * 31U + default_expr()->hash_code()) * 31U + size_t(replace());
}
CollectedPlanResult::Ptr CreateVariableExec::run() const {
    throw std::logic_error("CreateVariableExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::command::v2
