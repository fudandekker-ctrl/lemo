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
#include "lemo/catalyst/table_identifier.hpp"
#include <map>
namespace lemo::execution::command {
namespace table_description_detail {
using IdentifierFields = std::tuple<std::string, std::optional<std::string>, std::optional<std::string>>;
inline IdentifierFields store_identifier(catalyst::TableIdentifier id) {
    (void)catalyst::TableIdentifier(id.table, id.database, id.catalog);
    return {std::move(id.table), std::move(id.database), std::move(id.catalog)};
}
inline catalyst::TableIdentifier identifier(const IdentifierFields &id) { return catalyst::TableIdentifier(std::get<0>(id), std::get<1>(id), std::get<2>(id)); }
inline std::string json(const std::string &value) { return catalyst::AnyTreeNode::quote_json(value); }
inline std::string json(bool value) { return value ? "true" : "false"; }
inline std::string json(const std::optional<std::string> &value) { return value ? json(*value) : "null"; }
inline std::string json(const IdentifierFields &id) { return "{\"table\":" + json(std::get<0>(id)) + ",\"database\":" + json(std::get<1>(id)) + ",\"catalog\":" + json(std::get<2>(id)) + '}'; }
inline std::string json(const std::vector<std::string> &value) {
    std::string text = "[";
    for (const auto &entry : value) { if (text.size() > 1) text += ','; text += json(entry); }
    return text + ']';
}
inline std::string json(const std::map<std::string, std::string> &value) {
    std::string text = "{";
    for (const auto &entry : value) { if (text.size() > 1) text += ','; text += json(entry.first) + ':' + json(entry.second); }
    return text + '}';
}
}
class DropTableCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, bool, bool, bool> fields; };
    friend struct catalyst::NodeFactory<DropTableCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table_name, bool if_exists, bool is_view, bool purge) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table_name)), std::move(if_exists), std::move(is_view), std::move(purge)}};
    }
public:
    DropTableCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table_name() const { return table_description_detail::identifier(fields_.get<0>()); }
    const bool &if_exists() const { return fields_.get<1>(); }
    const bool &is_view() const { return fields_.get<2>(); }
    const bool &purge() const { return fields_.get<3>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("DropTableCommand LP has no enabled table command consumer"); }
    std::string node_name() const override { return "DropTableCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + table_description_detail::json(fields_.get<1>()) + ',' + table_description_detail::json(fields_.get<2>()) + ',' + table_description_detail::json(fields_.get<3>()); }
    JsonFields json_fields() const override { return {{"tableName", table_description_detail::json(fields_.get<0>())}, {"ifExists", table_description_detail::json(fields_.get<1>())}, {"isView", table_description_detail::json(fields_.get<2>())}, {"purge", table_description_detail::json(fields_.get<3>())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("DropTableCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<DropTableCommand>::make(access, table_name(), if_exists(), is_view(), purge());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("DropTableCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const DropTableCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>() && fields_.get<3>() == other.fields_.get<3>();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<table_description_detail::IdentifierFields, bool, bool, bool> fields_;
};
class AlterTableSetPropertiesCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, std::map<std::string, std::string>, bool> fields; };
    friend struct catalyst::NodeFactory<AlterTableSetPropertiesCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table_name, std::map<std::string, std::string> properties, bool is_view) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table_name)), std::move(properties), std::move(is_view)}};
    }
public:
    AlterTableSetPropertiesCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table_name() const { return table_description_detail::identifier(fields_.get<0>()); }
    const std::map<std::string, std::string> &properties() const { return fields_.get<1>(); }
    const bool &is_view() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("AlterTableSetPropertiesCommand LP has no enabled table command consumer"); }
    std::string node_name() const override { return "AlterTableSetPropertiesCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + table_description_detail::json(fields_.get<1>()) + ',' + table_description_detail::json(fields_.get<2>()); }
    JsonFields json_fields() const override { return {{"tableName", table_description_detail::json(fields_.get<0>())}, {"properties", table_description_detail::json(fields_.get<1>())}, {"isView", table_description_detail::json(fields_.get<2>())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AlterTableSetPropertiesCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<AlterTableSetPropertiesCommand>::make(access, table_name(), properties(), is_view());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterTableSetPropertiesCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const AlterTableSetPropertiesCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<table_description_detail::IdentifierFields, std::map<std::string, std::string>, bool> fields_;
};
class AlterTableUnsetPropertiesCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, std::vector<std::string>, bool, bool> fields; };
    friend struct catalyst::NodeFactory<AlterTableUnsetPropertiesCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table_name, std::vector<std::string> prop_keys, bool if_exists, bool is_view) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table_name)), std::move(prop_keys), std::move(if_exists), std::move(is_view)}};
    }
public:
    AlterTableUnsetPropertiesCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table_name() const { return table_description_detail::identifier(fields_.get<0>()); }
    const std::vector<std::string> &prop_keys() const { return fields_.get<1>(); }
    const bool &if_exists() const { return fields_.get<2>(); }
    const bool &is_view() const { return fields_.get<3>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("AlterTableUnsetPropertiesCommand LP has no enabled table command consumer"); }
    std::string node_name() const override { return "AlterTableUnsetPropertiesCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + table_description_detail::json(fields_.get<1>()) + ',' + table_description_detail::json(fields_.get<2>()) + ',' + table_description_detail::json(fields_.get<3>()); }
    JsonFields json_fields() const override { return {{"tableName", table_description_detail::json(fields_.get<0>())}, {"propKeys", table_description_detail::json(fields_.get<1>())}, {"ifExists", table_description_detail::json(fields_.get<2>())}, {"isView", table_description_detail::json(fields_.get<3>())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AlterTableUnsetPropertiesCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<AlterTableUnsetPropertiesCommand>::make(access, table_name(), prop_keys(), if_exists(), is_view());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterTableUnsetPropertiesCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const AlterTableUnsetPropertiesCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>() && fields_.get<3>() == other.fields_.get<3>();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<table_description_detail::IdentifierFields, std::vector<std::string>, bool, bool> fields_;
};
} // namespace lemo::execution::command
