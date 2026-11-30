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
#pragma once
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/catalyst/expressions/variable_reference.hpp"
namespace lemo::execution::command::v2 {
class SetVariableExec final : public datasources::v2::V2CommandExecNode<catalyst::UnaryLike<SparkPlan>> {
    using Shape = datasources::v2::V2CommandExecNode<catalyst::UnaryLike<SparkPlan>>;
    using StoredVariables = std::vector<cppgc::Member<const catalyst::VariableReference>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; PreparedSession session; StoredVariables variables; };
    friend struct catalyst::NodeFactory<SetVariableExec>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr,
        std::vector<PlanningBorrow<const catalyst::VariableReference>>, Ptr query);
public:
    using Variables = std::vector<PlanningBorrow<const catalyst::VariableReference>>;
    SetVariableExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, args.session, std::move(args.children), std::move(args.origin)), fields_(std::make_tuple(std::move(args.variables))) {}
    Variables variables() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredVariables>::read(access, fields_.get<0>()); }
    Ptr query() const { return child(); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "SetVariable"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25) + "," + query()->as_code(); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { auto values = variables(); return Expressions(values.begin(), values.end()); }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    CollectedPlanResult::Ptr run() const override;
private:
    catalyst::PlanningFields<StoredVariables> fields_;
};
} // namespace lemo::execution::command::v2
