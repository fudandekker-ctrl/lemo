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
// Spark 4.0.1 commands.scala ExternalCommandExecutor, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/command/runnable_command.hpp"
#include "lemo/execution/command/command_string_result.hpp"
#include "lemo/catalyst/util/case_insensitive_string_map.hpp"
namespace lemo::execution::command {
class ExternalCommandRunner : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const ExternalCommandRunner>;
    virtual std::vector<std::string> execute_command(const std::string &, const catalyst::CaseInsensitiveStringMap &) const = 0;
protected:
    explicit ExternalCommandRunner(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
// Typed native plugin lookup replaces JVM class loading only. A missing or
// incompatible runner returns null; lookup/configuration errors propagate.
class ExternalCommandRunnerRegistry : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const ExternalCommandRunnerRegistry>;
    virtual ExternalCommandRunner::Ptr lookup(const std::string &, const sql::internal::SQLConf &) const = 0;
protected:
    explicit ExternalCommandRunnerRegistry(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class ExternalCommandExecutor final : public LeafRunnableCommand {
    using Options = std::map<std::string, std::string>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children;
        std::tuple<cppgc::Member<const ExternalCommandRunner>, std::string, Options, cppgc::Member<const CommandStringResultRuntime>> fields; };
    friend struct catalyst::NodeFactory<ExternalCommandExecutor>;
    static GCArgs prepare(PlanningOwnerAccess &, ExternalCommandRunner::Ptr, std::string, Options, CommandStringResultRuntime::Ptr = {});
public:
    ExternalCommandExecutor(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    static PlanningBorrow<const ExternalCommandExecutor> create(PlanningOwnerAccess &, QueryExecutionSession::Ptr,
        const std::string &runner, std::string command, Options, CommandStringResultRuntime::Ptr, ExternalCommandRunnerRegistry::Ptr);
    Attributes output() const override {
        auto access = catalyst::CurrentAccess::get();
        return {catalyst::NodeFactory<catalyst::AttributeReference>::make(access, "command_output", duckdb::LogicalType::VARCHAR)};
    }
    ExternalCommandRunner::Ptr runner() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    const std::string &command() const { return fields_.get<1>(); }
    const Options &options() const { return fields_.get<2>(); }
    std::vector<std::string> execute() const { return runner()->execute_command(command(), catalyst::CaseInsensitiveStringMap(options())); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override {
        if (!text_runtime()) throw UnsupportedQueryExecutionPath("ExternalCommandExecutor description has no installed text result backend");
        return text_runtime()->rows(execute());
    }
    std::string node_name() const override { return "ExternalCommandExecutor"; }
    std::string arg_string(int32_t) const override { return command(); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const catalyst::LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    CommandStringResultRuntime::Ptr text_runtime() const { return catalyst::CurrentAccess::get().local(fields_.get<3>()); }
    catalyst::PlanningFields<cppgc::Member<const ExternalCommandRunner>, std::string, Options,
        cppgc::Member<const CommandStringResultRuntime>> fields_;
};
} // namespace lemo::execution::command
