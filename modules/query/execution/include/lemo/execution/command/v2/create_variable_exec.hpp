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
#pragma once
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/catalyst/expressions/expressions_evaluator.hpp"
#include "lemo/catalyst/plans/logical/column_definition.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
namespace lemo::execution::command::v2 {
class CreateVariableExec final : public datasources::v2::LeafV2CommandExec, public catalyst::ExpressionsEvaluator {
    using Shape = datasources::v2::LeafV2CommandExec;
    struct GCArgs {
        PreparedOrigin origin; PreparedChildren children; PreparedSession session;
        std::tuple<cppgc::Member<const catalyst::ResolvedIdentifier>, cppgc::Member<const catalyst::DefaultValueExpression>, bool> fields;
    };
    friend struct catalyst::NodeFactory<CreateVariableExec>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, PlanningBorrow<const catalyst::ResolvedIdentifier>,
        PlanningBorrow<const catalyst::DefaultValueExpression>, bool replace);
public:
    CreateVariableExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.children), std::move(args.origin), args.session), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::ResolvedIdentifier> resolved_identifier() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    PlanningBorrow<const catalyst::DefaultValueExpression> default_expr() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    bool replace() const { return fields_.get<2>(); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "CreateVariable"; }
    std::string arg_string(int32_t fields) const override { return resolved_identifier()->simple_string(fields) + ", " + default_expr()->simple_string(fields) + (replace() ? ", true" : ", false"); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"resolvedIdentifier", resolved_identifier()->to_json()}, {"defaultExpr", default_expr()->to_json()}, {"replace", replace() ? "true" : "false"}}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {default_expr()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    CollectedPlanResult::Ptr run() const override;
private:
    catalyst::PlanningFields<cppgc::Member<const catalyst::ResolvedIdentifier>, cppgc::Member<const catalyst::DefaultValueExpression>, bool> fields_;
};
} // namespace lemo::execution::command::v2
