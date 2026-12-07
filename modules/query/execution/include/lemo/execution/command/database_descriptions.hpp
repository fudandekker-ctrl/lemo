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
#include "lemo/catalyst/expressions/named_expression.hpp"
#include <map>
namespace lemo::execution::command {
namespace database_description_detail {
inline std::string json(const std::string &value) { return catalyst::AnyTreeNode::quote_json(value); }
inline std::string json(bool value) { return value ? "true" : "false"; }
inline std::string json(const std::optional<std::string> &value) { return value ? json(*value) : "null"; }
inline std::string json(const std::map<std::string, std::string> &value) {
    std::string text = "{";
    for (const auto &entry : value) { if (text.size() > 1) text += ','; text += json(entry.first) + ':' + json(entry.second); }
    return text + '}';
}
}
class CreateDatabaseCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::string, bool, std::optional<std::string>, std::optional<std::string>, std::map<std::string, std::string>> fields; };
    friend struct catalyst::NodeFactory<CreateDatabaseCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string database_name, bool if_not_exists, std::optional<std::string> path, std::optional<std::string> comment, std::map<std::string, std::string> props) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<command::RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(database_name), std::move(if_not_exists), std::move(path), std::move(comment), std::move(props)}};
    }
public:
    CreateDatabaseCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &database_name() const { return fields_.get<0>(); }
    const bool &if_not_exists() const { return fields_.get<1>(); }
    const std::optional<std::string> &path() const { return fields_.get<2>(); }
    const std::optional<std::string> &comment() const { return fields_.get<3>(); }
    const std::map<std::string, std::string> &props() const { return fields_.get<4>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("CreateDatabaseCommand LP has no enabled command consumer"); }
    std::string node_name() const override { return "CreateDatabaseCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return database_description_detail::json(database_name()) + ',' + database_description_detail::json(if_not_exists()) + ',' + database_description_detail::json(path()) + ',' + database_description_detail::json(comment()) + ',' + database_description_detail::json(props()); }
    JsonFields json_fields() const override { return {{"databaseName", database_description_detail::json(database_name())}, {"ifNotExists", database_description_detail::json(if_not_exists())}, {"path", database_description_detail::json(path())}, {"comment", database_description_detail::json(comment())}, {"props", database_description_detail::json(props())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CreateDatabaseCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<CreateDatabaseCommand>::make(access, database_name(), if_not_exists(), path(), comment(), props());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CreateDatabaseCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const CreateDatabaseCommand &>(plan);
        return database_name() == other.database_name() && if_not_exists() == other.if_not_exists() && path() == other.path() && comment() == other.comment() && props() == other.props();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<std::string, bool, std::optional<std::string>, std::optional<std::string>, std::map<std::string, std::string>> fields_;
};
class DropDatabaseCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::string, bool, bool> fields; };
    friend struct catalyst::NodeFactory<DropDatabaseCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string database_name, bool if_exists, bool cascade) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<command::RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(database_name), std::move(if_exists), std::move(cascade)}};
    }
public:
    DropDatabaseCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &database_name() const { return fields_.get<0>(); }
    const bool &if_exists() const { return fields_.get<1>(); }
    const bool &cascade() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("DropDatabaseCommand LP has no enabled command consumer"); }
    std::string node_name() const override { return "DropDatabaseCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return database_description_detail::json(database_name()) + ',' + database_description_detail::json(if_exists()) + ',' + database_description_detail::json(cascade()); }
    JsonFields json_fields() const override { return {{"databaseName", database_description_detail::json(database_name())}, {"ifExists", database_description_detail::json(if_exists())}, {"cascade", database_description_detail::json(cascade())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("DropDatabaseCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<DropDatabaseCommand>::make(access, database_name(), if_exists(), cascade());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("DropDatabaseCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const DropDatabaseCommand &>(plan);
        return database_name() == other.database_name() && if_exists() == other.if_exists() && cascade() == other.cascade();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<std::string, bool, bool> fields_;
};
class AlterDatabasePropertiesCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::string, std::map<std::string, std::string>> fields; };
    friend struct catalyst::NodeFactory<AlterDatabasePropertiesCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string database_name, std::map<std::string, std::string> props) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<command::RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(database_name), std::move(props)}};
    }
public:
    AlterDatabasePropertiesCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &database_name() const { return fields_.get<0>(); }
    const std::map<std::string, std::string> &props() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("AlterDatabasePropertiesCommand LP has no enabled command consumer"); }
    std::string node_name() const override { return "AlterDatabasePropertiesCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return database_description_detail::json(database_name()) + ',' + database_description_detail::json(props()); }
    JsonFields json_fields() const override { return {{"databaseName", database_description_detail::json(database_name())}, {"props", database_description_detail::json(props())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AlterDatabasePropertiesCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<AlterDatabasePropertiesCommand>::make(access, database_name(), props());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterDatabasePropertiesCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const AlterDatabasePropertiesCommand &>(plan);
        return database_name() == other.database_name() && props() == other.props();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<std::string, std::map<std::string, std::string>> fields_;
};
class AlterDatabaseSetLocationCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::string, std::string> fields; };
    friend struct catalyst::NodeFactory<AlterDatabaseSetLocationCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string database_name, std::string location) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<command::RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(database_name), std::move(location)}};
    }
public:
    AlterDatabaseSetLocationCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &database_name() const { return fields_.get<0>(); }
    const std::string &location() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("AlterDatabaseSetLocationCommand LP has no enabled command consumer"); }
    std::string node_name() const override { return "AlterDatabaseSetLocationCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return database_description_detail::json(database_name()) + ',' + database_description_detail::json(location()); }
    JsonFields json_fields() const override { return {{"databaseName", database_description_detail::json(database_name())}, {"location", database_description_detail::json(location())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AlterDatabaseSetLocationCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<AlterDatabaseSetLocationCommand>::make(access, database_name(), location());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterDatabaseSetLocationCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const AlterDatabaseSetLocationCommand &>(plan);
        return database_name() == other.database_name() && location() == other.location();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<std::string, std::string> fields_;
};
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
namespace lemo::execution::command {
class DescribeDatabaseCommand final : public LeafRunnableCommand {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children;
        std::tuple<std::string, bool, StoredOutput> fields; };
    friend struct catalyst::NodeFactory<DescribeDatabaseCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string database_name, bool extended, Attributes output) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        StoredOutput stored;
        for (const auto &attribute : output) {
            if (!attribute) throw std::invalid_argument("DescribeDatabaseCommand requires output Attributes");
            stored.push_back(access.member(attribute));
        }
        return {std::move(origin), std::move(children), {std::move(database_name), extended, std::move(stored)}};
    }
public:
    DescribeDatabaseCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &database_name() const { return fields_.get<0>(); }
    bool extended() const { return fields_.get<1>(); }
    Attributes output() const override {
        auto access = CurrentAccess::get();
        return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<2>());
    }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("DescribeDatabaseCommand LP has no enabled command consumer"); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DescribeDatabaseCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return quote_json(database_name()) + ',' + (extended() ? "true" : "false") + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"databaseName", quote_json(database_name())}, {"extended", extended() ? "true" : "false"}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("DescribeDatabaseCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<DescribeDatabaseCommand>::make(access, database_name(), extended(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expression : expressions) {
            const auto attr = access.cast<const catalyst::Attribute>(expression);
            if (!attr) throw std::invalid_argument("DescribeDatabaseCommand output requires Attribute");
            attrs.push_back(attr);
        }
        return catalyst::NodeFactory<DescribeDatabaseCommand>::make(access, database_name(), extended(), std::move(attrs));
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const DescribeDatabaseCommand &>(plan);
        if (database_name() != other.database_name() || extended() != other.extended()) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<std::string>{}(database_name());
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(extended());
        for (const auto &attr : output()) add(attr->hash_code());
        return hash;
    }
private:
    std::string output_json() const {
        std::string result = "[";
        for (const auto &attr : output()) { if (result.size() > 1) result += ','; result += attr->to_json(); }
        return result + ']';
    }
    catalyst::PlanningFields<std::string, bool, StoredOutput> fields_;
};
} // namespace lemo::execution::command
