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
// Spark 4.0.1 commands.scala ExplainCommand, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/command/runnable_command.hpp"
#include "lemo/execution/command/command_string_result.hpp"
#include "lemo/execution/explain_mode.hpp"
namespace lemo::execution::command {
class ExplainFormatter : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const ExplainFormatter>;
    virtual std::string explain(QueryExecution::Ptr, ExplainMode) const = 0;
protected:
    explicit ExplainFormatter(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class DefaultExplainFormatter final : public ExplainFormatter {
    using GCArgs = std::tuple<>;
    friend struct catalyst::NodeFactory<DefaultExplainFormatter>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    DefaultExplainFormatter(PlanningOwnerAccess &access, GCArgs &&) noexcept : ExplainFormatter(access) {}
    std::string explain(QueryExecution::Ptr, ExplainMode) const override;
};
class ExplainCommand final : public LeafRunnableCommand, public catalyst::SupervisingCommandRole {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children;
        std::tuple<cppgc::Member<const catalyst::LogicalPlan>, ExplainMode, cppgc::Member<const CommandStringResultRuntime>,
            cppgc::Member<const ExplainFormatter>, cppgc::Member<const catalyst::Attribute>> fields; };
    friend struct catalyst::NodeFactory<ExplainCommand>;
    static GCArgs prepare(PlanningOwnerAccess &, catalyst::LogicalPlan::Ptr, ExplainMode,
        CommandStringResultRuntime::Ptr = {}, ExplainFormatter::Ptr = {});
public:
    ExplainCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::LogicalPlan::Ptr logical_plan() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    ExplainMode mode() const { return fields_.get<1>(); }
    Attributes output() const override { return {catalyst::CurrentAccess::get().local(fields_.get<4>())}; }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override;
    catalyst::LogicalPlan::Ptr with_transformed_supervised_plan(
        const std::function<catalyst::LogicalPlan::Ptr(const catalyst::LogicalPlan::Ptr &)> &) const override;
    std::string node_name() const override { return "ExplainCommand"; }
    std::string arg_string(int32_t fields) const override { return std::string(explain_mode_name(mode())) + " " + logical_plan()->simple_string(fields); }
    std::string code_arguments() const override { return logical_plan()->as_code() + ',' + quote_json(explain_mode_name(mode())); }
    JsonFields json_fields() const override { return {{"logicalPlan", logical_plan()->to_json()}, {"mode", quote_json(explain_mode_name(mode()))}}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const catalyst::LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    CommandStringResultRuntime::Ptr text_runtime() const { return catalyst::CurrentAccess::get().local(fields_.get<2>()); }
    ExplainFormatter::Ptr formatter() const { return catalyst::CurrentAccess::get().local(fields_.get<3>()); }
    catalyst::PlanningFields<cppgc::Member<const catalyst::LogicalPlan>, ExplainMode,
        cppgc::Member<const CommandStringResultRuntime>, cppgc::Member<const ExplainFormatter>, cppgc::Member<const catalyst::Attribute>> fields_;
};
} // namespace lemo::execution::command
