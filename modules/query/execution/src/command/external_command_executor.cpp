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
#include "lemo/execution/command/external_command_executor.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
namespace lemo::execution::command {
ExternalCommandExecutor::GCArgs ExternalCommandExecutor::prepare(PlanningOwnerAccess &access,
        ExternalCommandRunner::Ptr runner, std::string command, Options options, CommandStringResultRuntime::Ptr text) {
    if (!runner) throw std::invalid_argument("external command requires its actual runner");
    return {capture_origin(), prepare_children(access, {}), {access.member(runner), std::move(command), std::move(options), access.member(text)}};
}
PlanningBorrow<const ExternalCommandExecutor> ExternalCommandExecutor::create(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, const std::string &name, std::string command, Options options,
        CommandStringResultRuntime::Ptr text, ExternalCommandRunnerRegistry::Ptr registry) {
    if (!session || !registry) throw std::invalid_argument("external command requires actual Session and plugin registry");
    const auto conf = session->sql_conf();
    if (!conf) throw UnsupportedQueryExecutionPath("external command requires actual query SQLConf");
    const auto runner = registry->lookup(name, *conf);
    if (!runner) throw catalyst::AnalysisException("_LEGACY_ERROR_TEMP_1327", "", {{"runner", name}}, {},
        "Command execution in runner is unsupported: " + name);
    return catalyst::NodeFactory<ExternalCommandExecutor>::make(access, runner, std::move(command), std::move(options), text);
}
std::string ExternalCommandExecutor::code_arguments() const {
    const auto fields = json_fields();
    return fields[0].second + ',' + fields[1].second + ',' + fields[2].second;
}
ExternalCommandExecutor::JsonFields ExternalCommandExecutor::json_fields() const {
    std::string text = "{";
    for (const auto &entry : options()) {
        if (text.size() > 1) text += ',';
        text += quote_json(entry.first) + ':' + quote_json(entry.second);
    }
    // The native plugin is an opaque managed identity, never a row payload or
    // an address. Product equality still compares the actual managed runner.
    return {{"runnerIdentity", std::to_string(catalyst::CurrentAccess::get().identity_hash(runner()))},
        {"command", quote_json(command())}, {"options", text + '}'}};
}
catalyst::LogicalPlan::Ptr ExternalCommandExecutor::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ExternalCommandExecutor is a source leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ExternalCommandExecutor>::make(access, runner(), command(), options(), text_runtime());
}
catalyst::LogicalPlan::Ptr ExternalCommandExecutor::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("external command has no ordinary expressions");
    return copy_with_children({});
}
bool ExternalCommandExecutor::same_parameters(const catalyst::LogicalPlan &plan) const {
    const auto &other = static_cast<const ExternalCommandExecutor &>(plan);
    return runner() == other.runner() && command() == other.command() && options() == other.options();
}
size_t ExternalCommandExecutor::parameter_hash() const {
    size_t hash = std::hash<const void *>{}(&*runner()) ^ std::hash<std::string>{}(command());
    for (const auto &entry : options()) hash = hash * 31 + std::hash<std::string>{}(entry.first) + std::hash<std::string>{}(entry.second);
    return hash;
}
} // namespace lemo::execution::command
