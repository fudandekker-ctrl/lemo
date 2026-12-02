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
#include "lemo/execution/command/table_descriptions.hpp"
namespace lemo::execution::command {
namespace partition_description_detail {
using table_description_detail::json;
inline std::string json(const std::vector<std::map<std::string, std::string>> &value) {
    std::string text = "[";
    for (const auto &entry : value) { if (text.size() > 1) text += ','; text += json(entry); }
    return text + ']';
}
inline std::string json(const std::vector<std::pair<std::map<std::string, std::string>, std::optional<std::string>>> &value) {
    std::string text = "[";
    for (const auto &entry : value) { if (text.size() > 1) text += ','; text += '[' + json(entry.first) + ',' + json(entry.second) + ']'; }
    return text + ']';
}
}
class AlterTableSerDePropertiesCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, std::optional<std::string>, std::optional<std::map<std::string, std::string>>, std::optional<std::map<std::string, std::string>>> fields; };
    friend struct catalyst::NodeFactory<AlterTableSerDePropertiesCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table_name, std::optional<std::string> serde_class_name, std::optional<std::map<std::string, std::string>> serde_properties, std::optional<std::map<std::string, std::string>> part_spec) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        if (!serde_class_name && !serde_properties)
            throw std::invalid_argument("ALTER TABLE attempted to set neither serde class name nor serde properties");
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table_name)), std::move(serde_class_name), std::move(serde_properties), std::move(part_spec)}};
    }
public:
    AlterTableSerDePropertiesCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table_name() const { return table_description_detail::identifier(fields_.get<0>()); }
    const std::optional<std::string> &serde_class_name() const { return fields_.get<1>(); }
    const std::optional<std::map<std::string, std::string>> &serde_properties() const { return fields_.get<2>(); }
    const std::optional<std::map<std::string, std::string>> &part_spec() const { return fields_.get<3>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("AlterTableSerDePropertiesCommand LP has no enabled table command consumer"); }
    std::string node_name() const override { return "AlterTableSerDePropertiesCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return partition_description_detail::json(fields_.get<0>()) + ',' + partition_description_detail::json(fields_.get<1>()) + ',' + partition_description_detail::json(fields_.get<2>()) + ',' + partition_description_detail::json(fields_.get<3>()); }
    JsonFields json_fields() const override { return {{"tableName", partition_description_detail::json(fields_.get<0>())}, {"serdeClassName", partition_description_detail::json(fields_.get<1>())}, {"serdeProperties", partition_description_detail::json(fields_.get<2>())}, {"partSpec", partition_description_detail::json(fields_.get<3>())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AlterTableSerDePropertiesCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<AlterTableSerDePropertiesCommand>::make(access, table_name(), serde_class_name(), serde_properties(), part_spec());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterTableSerDePropertiesCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const AlterTableSerDePropertiesCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>() && fields_.get<3>() == other.fields_.get<3>();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<table_description_detail::IdentifierFields, std::optional<std::string>, std::optional<std::map<std::string, std::string>>, std::optional<std::map<std::string, std::string>>> fields_;
};
class AlterTableAddPartitionCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, std::vector<std::pair<std::map<std::string, std::string>, std::optional<std::string>>>, bool> fields; };
    friend struct catalyst::NodeFactory<AlterTableAddPartitionCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table_name, std::vector<std::pair<std::map<std::string, std::string>, std::optional<std::string>>> partition_specs_and_locs, bool if_not_exists) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table_name)), std::move(partition_specs_and_locs), std::move(if_not_exists)}};
    }
public:
    AlterTableAddPartitionCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table_name() const { return table_description_detail::identifier(fields_.get<0>()); }
    const std::vector<std::pair<std::map<std::string, std::string>, std::optional<std::string>>> &partition_specs_and_locs() const { return fields_.get<1>(); }
    const bool &if_not_exists() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("AlterTableAddPartitionCommand LP has no enabled table command consumer"); }
    std::string node_name() const override { return "AlterTableAddPartitionCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return partition_description_detail::json(fields_.get<0>()) + ',' + partition_description_detail::json(fields_.get<1>()) + ',' + partition_description_detail::json(fields_.get<2>()); }
    JsonFields json_fields() const override { return {{"tableName", partition_description_detail::json(fields_.get<0>())}, {"partitionSpecsAndLocs", partition_description_detail::json(fields_.get<1>())}, {"ifNotExists", partition_description_detail::json(fields_.get<2>())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AlterTableAddPartitionCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<AlterTableAddPartitionCommand>::make(access, table_name(), partition_specs_and_locs(), if_not_exists());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterTableAddPartitionCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const AlterTableAddPartitionCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<table_description_detail::IdentifierFields, std::vector<std::pair<std::map<std::string, std::string>, std::optional<std::string>>>, bool> fields_;
};
class AlterTableRenamePartitionCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, std::map<std::string, std::string>, std::map<std::string, std::string>> fields; };
    friend struct catalyst::NodeFactory<AlterTableRenamePartitionCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table_name, std::map<std::string, std::string> old_partition, std::map<std::string, std::string> new_partition) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table_name)), std::move(old_partition), std::move(new_partition)}};
    }
public:
    AlterTableRenamePartitionCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table_name() const { return table_description_detail::identifier(fields_.get<0>()); }
    const std::map<std::string, std::string> &old_partition() const { return fields_.get<1>(); }
    const std::map<std::string, std::string> &new_partition() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("AlterTableRenamePartitionCommand LP has no enabled table command consumer"); }
    std::string node_name() const override { return "AlterTableRenamePartitionCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return partition_description_detail::json(fields_.get<0>()) + ',' + partition_description_detail::json(fields_.get<1>()) + ',' + partition_description_detail::json(fields_.get<2>()); }
    JsonFields json_fields() const override { return {{"tableName", partition_description_detail::json(fields_.get<0>())}, {"oldPartition", partition_description_detail::json(fields_.get<1>())}, {"newPartition", partition_description_detail::json(fields_.get<2>())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AlterTableRenamePartitionCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<AlterTableRenamePartitionCommand>::make(access, table_name(), old_partition(), new_partition());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterTableRenamePartitionCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const AlterTableRenamePartitionCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<table_description_detail::IdentifierFields, std::map<std::string, std::string>, std::map<std::string, std::string>> fields_;
};
class AlterTableDropPartitionCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, std::vector<std::map<std::string, std::string>>, bool, bool, bool> fields; };
    friend struct catalyst::NodeFactory<AlterTableDropPartitionCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table_name, std::vector<std::map<std::string, std::string>> specs, bool if_exists, bool purge, bool retain_data) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table_name)), std::move(specs), std::move(if_exists), std::move(purge), std::move(retain_data)}};
    }
public:
    AlterTableDropPartitionCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table_name() const { return table_description_detail::identifier(fields_.get<0>()); }
    const std::vector<std::map<std::string, std::string>> &specs() const { return fields_.get<1>(); }
    const bool &if_exists() const { return fields_.get<2>(); }
    const bool &purge() const { return fields_.get<3>(); }
    const bool &retain_data() const { return fields_.get<4>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("AlterTableDropPartitionCommand LP has no enabled table command consumer"); }
    std::string node_name() const override { return "AlterTableDropPartitionCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return partition_description_detail::json(fields_.get<0>()) + ',' + partition_description_detail::json(fields_.get<1>()) + ',' + partition_description_detail::json(fields_.get<2>()) + ',' + partition_description_detail::json(fields_.get<3>()) + ',' + partition_description_detail::json(fields_.get<4>()); }
    JsonFields json_fields() const override { return {{"tableName", partition_description_detail::json(fields_.get<0>())}, {"specs", partition_description_detail::json(fields_.get<1>())}, {"ifExists", partition_description_detail::json(fields_.get<2>())}, {"purge", partition_description_detail::json(fields_.get<3>())}, {"retainData", partition_description_detail::json(fields_.get<4>())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AlterTableDropPartitionCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<AlterTableDropPartitionCommand>::make(access, table_name(), specs(), if_exists(), purge(), retain_data());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterTableDropPartitionCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const AlterTableDropPartitionCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>() && fields_.get<3>() == other.fields_.get<3>() && fields_.get<4>() == other.fields_.get<4>();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<table_description_detail::IdentifierFields, std::vector<std::map<std::string, std::string>>, bool, bool, bool> fields_;
};
class RepairTableCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, bool, bool, std::string> fields; };
    friend struct catalyst::NodeFactory<RepairTableCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table_name, bool enable_add_partitions, bool enable_drop_partitions, std::string cmd = "MSCK REPAIR TABLE") {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table_name)), std::move(enable_add_partitions), std::move(enable_drop_partitions), std::move(cmd)}};
    }
public:
    inline static constexpr const char *num_files = "numFiles";
    inline static constexpr const char *total_size = "totalSize";
    inline static constexpr const char *ddl_time = "transient_lastDdlTime";
    RepairTableCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table_name() const { return table_description_detail::identifier(fields_.get<0>()); }
    const bool &enable_add_partitions() const { return fields_.get<1>(); }
    const bool &enable_drop_partitions() const { return fields_.get<2>(); }
    const std::string &cmd() const { return fields_.get<3>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("RepairTableCommand LP has no enabled table command consumer"); }
    std::string node_name() const override { return "RepairTableCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return partition_description_detail::json(fields_.get<0>()) + ',' + partition_description_detail::json(fields_.get<1>()) + ',' + partition_description_detail::json(fields_.get<2>()) + ',' + partition_description_detail::json(fields_.get<3>()); }
    JsonFields json_fields() const override { return {{"tableName", partition_description_detail::json(fields_.get<0>())}, {"enableAddPartitions", partition_description_detail::json(fields_.get<1>())}, {"enableDropPartitions", partition_description_detail::json(fields_.get<2>())}, {"cmd", partition_description_detail::json(fields_.get<3>())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("RepairTableCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<RepairTableCommand>::make(access, table_name(), enable_add_partitions(), enable_drop_partitions(), cmd());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("RepairTableCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const RepairTableCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>() && fields_.get<3>() == other.fields_.get<3>();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<table_description_detail::IdentifierFields, bool, bool, std::string> fields_;
};
class AlterTableSetLocationCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, std::optional<std::map<std::string, std::string>>, std::string> fields; };
    friend struct catalyst::NodeFactory<AlterTableSetLocationCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table_name, std::optional<std::map<std::string, std::string>> partition_spec, std::string location) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table_name)), std::move(partition_spec), std::move(location)}};
    }
public:
    AlterTableSetLocationCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table_name() const { return table_description_detail::identifier(fields_.get<0>()); }
    const std::optional<std::map<std::string, std::string>> &partition_spec() const { return fields_.get<1>(); }
    const std::string &location() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("AlterTableSetLocationCommand LP has no enabled table command consumer"); }
    std::string node_name() const override { return "AlterTableSetLocationCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return partition_description_detail::json(fields_.get<0>()) + ',' + partition_description_detail::json(fields_.get<1>()) + ',' + partition_description_detail::json(fields_.get<2>()); }
    JsonFields json_fields() const override { return {{"tableName", partition_description_detail::json(fields_.get<0>())}, {"partitionSpec", partition_description_detail::json(fields_.get<1>())}, {"location", partition_description_detail::json(fields_.get<2>())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AlterTableSetLocationCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<AlterTableSetLocationCommand>::make(access, table_name(), partition_spec(), location());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterTableSetLocationCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const AlterTableSetLocationCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<table_description_detail::IdentifierFields, std::optional<std::map<std::string, std::string>>, std::string> fields_;
};
class LoadDataCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, std::string, bool, bool, std::optional<std::map<std::string, std::string>>> fields; };
    friend struct catalyst::NodeFactory<LoadDataCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier table, std::string path, bool is_local, bool is_overwrite, std::optional<std::map<std::string, std::string>> partition) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(table)), std::move(path), std::move(is_local), std::move(is_overwrite), std::move(partition)}};
    }
public:
    LoadDataCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier table() const { return table_description_detail::identifier(fields_.get<0>()); }
    const std::string &path() const { return fields_.get<1>(); }
    const bool &is_local() const { return fields_.get<2>(); }
    const bool &is_overwrite() const { return fields_.get<3>(); }
    const std::optional<std::map<std::string, std::string>> &partition() const { return fields_.get<4>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("LoadDataCommand LP has no enabled table command consumer"); }
    std::string node_name() const override { return "LoadDataCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return partition_description_detail::json(fields_.get<0>()) + ',' + partition_description_detail::json(fields_.get<1>()) + ',' + partition_description_detail::json(fields_.get<2>()) + ',' + partition_description_detail::json(fields_.get<3>()) + ',' + partition_description_detail::json(fields_.get<4>()); }
    JsonFields json_fields() const override { return {{"table", partition_description_detail::json(fields_.get<0>())}, {"path", partition_description_detail::json(fields_.get<1>())}, {"isLocal", partition_description_detail::json(fields_.get<2>())}, {"isOverwrite", partition_description_detail::json(fields_.get<3>())}, {"partition", partition_description_detail::json(fields_.get<4>())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("LoadDataCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<LoadDataCommand>::make(access, table(), path(), is_local(), is_overwrite(), partition());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("LoadDataCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const LoadDataCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>() && fields_.get<3>() == other.fields_.get<3>() && fields_.get<4>() == other.fields_.get<4>();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<table_description_detail::IdentifierFields, std::string, bool, bool, std::optional<std::map<std::string, std::string>>> fields_;
};
} // namespace lemo::execution::command
