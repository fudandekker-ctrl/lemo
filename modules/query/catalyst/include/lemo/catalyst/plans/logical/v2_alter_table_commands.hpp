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
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/catalog/table_catalog.hpp"

namespace lemo::catalyst {
// v2AlterTableCommands.scala. These nodes describe metadata changes only.
class AlterTableCommand : public UnaryCommand {
protected:
    using UnaryCommand::UnaryCommand;
public:
    using Changes = std::vector<TableChange::Ptr>;
    Ptr table() const { return child(); }
    virtual Changes changes() const = 0;
};
class CommentOnTable final : public AlterTableCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::string> fields; };
    friend struct NodeFactory<CommentOnTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, std::string comment) {
        Children raw_children{std::move(table)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(comment)}};
    }
public:
    CommentOnTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AlterTableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &comment() const { return fields_.get<0>(); }
    Changes changes() const override {
        auto access = CurrentAccess::get();
        return {TableChange::set_property(access, TableCatalog::PROP_COMMENT, comment())};
    }
    void Trace(cppgc::Visitor *visitor) const override { AlterTableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "CommentOnTable"; }
    std::string arg_string(int32_t) const override { return quote_json(comment()); }
    std::string code_arguments() const override { return table()->as_code() + ',' + quote_json(comment()); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"comment", quote_json(comment())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<CommentOnTable>::make(access, children.at(0), comment());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CommentOnTable has no expression fields");
        return copy_with_children({table()});
    }
    bool same_parameters(const LogicalPlan &plan) const override { return comment() == static_cast<const CommentOnTable &>(plan).comment(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(comment()); }
private:
    PlanningFields<std::string> fields_;
};
class AlterTableCollation final : public AlterTableCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::string> fields; };
    friend struct NodeFactory<AlterTableCollation>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, std::string collation) {
        Children raw_children{std::move(table)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(collation)}};
    }
public:
    AlterTableCollation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AlterTableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &collation() const { return fields_.get<0>(); }
    Changes changes() const override {
        auto access = CurrentAccess::get();
        return {TableChange::set_property(access, TableCatalog::PROP_COLLATION, collation())};
    }
    void Trace(cppgc::Visitor *visitor) const override { AlterTableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "AlterTableCollation"; }
    std::string arg_string(int32_t) const override { return quote_json(collation()); }
    std::string code_arguments() const override { return table()->as_code() + ',' + quote_json(collation()); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"collation", quote_json(collation())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<AlterTableCollation>::make(access, children.at(0), collation());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterTableCollation has no expression fields");
        return copy_with_children({table()});
    }
    bool same_parameters(const LogicalPlan &plan) const override { return collation() == static_cast<const AlterTableCollation &>(plan).collation(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(collation()); }
private:
    PlanningFields<std::string> fields_;
};
class SetTableLocation final : public AlterTableCommand {
public:
    using PartitionSpec = std::map<std::string, std::string>;
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::optional<PartitionSpec>, std::string> fields; };
    friend struct NodeFactory<SetTableLocation>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, std::optional<PartitionSpec> partition, std::string location) {
        Children raw_children{std::move(table)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(partition), std::move(location)}};
    }
public:
    SetTableLocation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AlterTableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::optional<PartitionSpec> &partition_spec() const { return fields_.get<0>(); }
    const std::string &location() const { return fields_.get<1>(); }
    Changes changes() const override {
        // Source Option.nonEmpty rejects Some(emptyMap), too. This failure is
        // deferred until changes(), rather than invalidating the descriptor.
        if (partition_spec()) throw std::invalid_argument("ALTER TABLE SET LOCATION with a partition is not supported for v2 tables");
        auto access = CurrentAccess::get();
        return {TableChange::set_property(access, TableCatalog::PROP_LOCATION, location())};
    }
    void Trace(cppgc::Visitor *visitor) const override { AlterTableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "SetTableLocation"; }
    std::string arg_string(int32_t) const override { return quote_json(location()); }
    std::string code_arguments() const override { return table()->as_code() + ',' + partition_json() + ',' + quote_json(location()); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"partitionSpec", partition_json()}, {"location", quote_json(location())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<SetTableLocation>::make(access, children.at(0), partition_spec(), location());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("SetTableLocation has no expression fields");
        return copy_with_children({table()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const SetTableLocation &>(plan);
        return partition_spec() == other.partition_spec() && location() == other.location();
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<std::string>{}(location());
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(partition_spec().has_value());
        if (partition_spec()) for (const auto &entry : *partition_spec()) {
            add(std::hash<std::string>{}(entry.first)); add(std::hash<std::string>{}(entry.second));
        }
        return hash;
    }
private:
    std::string partition_json() const {
        if (!partition_spec()) return "null";
        std::string value = "{";
        for (const auto &entry : *partition_spec()) {
            if (value.size() > 1) value += ',';
            value += quote_json(entry.first) + ':' + quote_json(entry.second);
        }
        return value + '}';
    }
    PlanningFields<std::optional<PartitionSpec>, std::string> fields_;
};
class SetTableProperties final : public AlterTableCommand {
public:
    using Properties = std::map<std::string, std::string>;
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<Properties> fields; };
    friend struct NodeFactory<SetTableProperties>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, Properties properties) {
        Children raw_children{std::move(table)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(properties)}};
    }
public:
    SetTableProperties(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AlterTableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const Properties &properties() const { return fields_.get<0>(); }
    Changes changes() const override {
        auto access = CurrentAccess::get();
        Changes result;
        for (const auto &entry : properties()) result.push_back(TableChange::set_property(access, entry.first, entry.second));
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { AlterTableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "SetTableProperties"; }
    std::string arg_string(int32_t) const override {
        std::string value = "{";
        for (const auto &entry : properties()) {
            if (value.size() > 1) value += ',';
            value += quote_json(entry.first) + ':' + quote_json(entry.second);
        }
        return value + '}';
    }
    std::string code_arguments() const override { return table()->as_code() + ',' + arg_string(25); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"properties", arg_string(25)}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<SetTableProperties>::make(access, children.at(0), properties());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("SetTableProperties has no expression fields");
        return copy_with_children({table()});
    }
    bool same_parameters(const LogicalPlan &plan) const override { return properties() == static_cast<const SetTableProperties &>(plan).properties(); }
    size_t parameter_hash() const override {
        size_t hash = 0;
        for (const auto &entry : properties()) for (const auto &text : {entry.first, entry.second})
            hash ^= std::hash<std::string>{}(text) + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    PlanningFields<Properties> fields_;
};
class UnsetTableProperties final : public AlterTableCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::vector<std::string>, bool> fields; };
    friend struct NodeFactory<UnsetTableProperties>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr table, std::vector<std::string> keys, bool if_exists) {
        Children raw_children{std::move(table)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(keys), if_exists}};
    }
public:
    UnsetTableProperties(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AlterTableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &property_keys() const { return fields_.get<0>(); }
    bool if_exists() const { return fields_.get<1>(); }
    Changes changes() const override {
        auto access = CurrentAccess::get();
        Changes result;
        for (const auto &key : property_keys()) result.push_back(TableChange::remove_property(access, key));
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { AlterTableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnsetTableProperties"; }
    std::string arg_string(int32_t) const override {
        std::string value = "[";
        for (const auto &key : property_keys()) { if (value.size() > 1) value += ','; value += quote_json(key); }
        return value + ']';
    }
    std::string code_arguments() const override { return table()->as_code() + ',' + arg_string(25) + ',' + (if_exists() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"table", table()->to_json()}, {"propertyKeys", arg_string(25)}, {"ifExists", if_exists() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<UnsetTableProperties>::make(access, children.at(0), property_keys(), if_exists());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("UnsetTableProperties has no expression fields");
        return copy_with_children({table()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const UnsetTableProperties &>(plan);
        return property_keys() == other.property_keys() && if_exists() == other.if_exists();
    }
    size_t parameter_hash() const override {
        size_t hash = if_exists();
        for (const auto &key : property_keys()) hash ^= std::hash<std::string>{}(key) + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    PlanningFields<std::vector<std::string>, bool> fields_;
};
} // namespace lemo::catalyst
