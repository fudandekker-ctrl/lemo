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
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/command/runnable_command.hpp"
#include "lemo/execution/cache_manager.hpp"
namespace lemo::execution::command {
namespace database_description_detail {
inline std::string json(const std::string &value) { return catalyst::AnyTreeNode::quote_json(value); }
inline std::string json(bool value) { return value ? "true" : "false"; }
inline std::string json(const std::optional<std::string> &value) { return value ? json(*value) : "null"; }
}
class AnalyzeTablesCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::optional<std::string>, bool> fields; };
    friend struct catalyst::NodeFactory<AnalyzeTablesCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::optional<std::string> database_name, bool no_scan) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<command::RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(database_name), std::move(no_scan)}};
    }
public:
    AnalyzeTablesCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::optional<std::string> &database_name() const { return fields_.get<0>(); }
    const bool &no_scan() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("AnalyzeTablesCommand LP has no enabled command consumer"); }
    std::string node_name() const override { return "AnalyzeTablesCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return database_description_detail::json(database_name()) + ',' + database_description_detail::json(no_scan()); }
    JsonFields json_fields() const override { return {{"databaseName", database_description_detail::json(database_name())}, {"noScan", database_description_detail::json(no_scan())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AnalyzeTablesCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<AnalyzeTablesCommand>::make(access, database_name(), no_scan());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AnalyzeTablesCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const AnalyzeTablesCommand &>(plan);
        return database_name() == other.database_name() && no_scan() == other.no_scan();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<std::optional<std::string>, bool> fields_;
};
} // namespace lemo::execution::command
namespace lemo::execution::datasources {
using command::LeafRunnableCommand;
class RefreshResource final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::string> fields; };
    friend struct catalyst::NodeFactory<RefreshResource>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string path) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<command::RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(path)}};
    }
public:
    RefreshResource(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &path() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr session) const override {
        if (!session) throw UnsupportedQueryExecutionPath("REFRESH requires the active session cache manager");
        const auto manager = session->cache_manager();
        if (!manager) throw UnsupportedQueryExecutionPath("REFRESH requires the active session cache manager");
        const auto result = CollectedPlanResult::empty(output());
        manager->recache_by_path(session, path());
        return result;
    }
    std::string node_name() const override { return "RefreshResource"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return command::database_description_detail::json(path()); }
    JsonFields json_fields() const override { return {{"path", command::database_description_detail::json(path())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("RefreshResource is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<RefreshResource>::make(access, path());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("RefreshResource has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const RefreshResource &>(plan);
        return path() == other.path();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<std::string> fields_;
};
} // namespace lemo::execution::datasources
