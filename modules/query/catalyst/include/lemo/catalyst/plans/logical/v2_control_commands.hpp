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

namespace lemo::catalyst {
// v2Commands.scala: immutable logical descriptions; no catalog or file operations.
class RecoverPartitions final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<> fields; };
    friend struct NodeFactory<RecoverPartitions>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {}};
    }
public:
    RecoverPartitions(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "RecoverPartitions"; }
    std::string arg_string(int32_t) const override { return ""; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<RecoverPartitions>::make(access, children.at(0));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("RecoverPartitions has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override {
        size_t hash = 0;
        return hash;
    }
private:
    PlanningFields<> fields_;
};
class LoadData final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::string, bool, bool, std::optional<std::map<std::string, std::string>>> fields; };
    friend struct NodeFactory<LoadData>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::string path, bool is_local, bool is_overwrite, std::optional<std::map<std::string, std::string>> partition) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(path), std::move(is_local), std::move(is_overwrite), std::move(partition)}};
    }
public:
    LoadData(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string & path() const { return fields_.get<0>(); }
    bool is_local() const { return fields_.get<1>(); }
    bool is_overwrite() const { return fields_.get<2>(); }
    const std::optional<std::map<std::string, std::string>> & partition() const { return fields_.get<3>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "LoadData"; }
    std::string arg_string(int32_t) const override { return path_json() + ',' + is_local_json() + ',' + is_overwrite_json() + ',' + partition_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"path", path_json()}, {"isLocal", is_local_json()}, {"isOverwrite", is_overwrite_json()}, {"partition", partition_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<LoadData>::make(access, children.at(0), path(), is_local(), is_overwrite(), partition());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("LoadData has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const LoadData &>(plan);
        return path() == other.path() && is_local() == other.is_local() && is_overwrite() == other.is_overwrite() && partition() == other.partition();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(std::hash<std::string>{}(path()));
        add(is_local());
        add(is_overwrite());
        add(partition().has_value()); if (partition()) { add((*partition()).size()); for (const auto &entry_1 : (*partition())) { add(std::hash<std::string>{}(entry_1.first)); add(std::hash<std::string>{}(entry_1.second)); } }
        return hash;
    }
private:
    std::string path_json() const { return quote_json(path()); }
    std::string is_local_json() const { return std::string(is_local() ? "true" : "false"); }
    std::string is_overwrite_json() const { return std::string(is_overwrite() ? "true" : "false"); }
    std::string partition_json() const { return (partition().has_value() ? [&]() { std::string result = "{"; for (const auto &item_1 : (*partition())) { if (result.size() > 1) result += ','; result += quote_json(item_1.first) + ':' + quote_json(item_1.second); } return result + '}'; }() : std::string("null")); }
    PlanningFields<std::string, bool, bool, std::optional<std::map<std::string, std::string>>> fields_;
};
class TruncateTable final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<> fields; };
    friend struct NodeFactory<TruncateTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {}};
    }
public:
    TruncateTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr table() const { return child(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "TruncateTable"; }
    std::string arg_string(int32_t) const override { return ""; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"table", child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<TruncateTable>::make(access, children.at(0));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("TruncateTable has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override {
        size_t hash = 0;
        return hash;
    }
private:
    PlanningFields<> fields_;
};
class DropView final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<bool> fields; };
    friend struct NodeFactory<DropView>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool if_exists) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(if_exists)}};
    }
public:
    DropView(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool if_exists() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DropView"; }
    std::string arg_string(int32_t) const override { return if_exists_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"ifExists", if_exists_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<DropView>::make(access, children.at(0), if_exists());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("DropView has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const DropView &>(plan);
        return if_exists() == other.if_exists();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(if_exists());
        return hash;
    }
private:
    std::string if_exists_json() const { return std::string(if_exists() ? "true" : "false"); }
    PlanningFields<bool> fields_;
};
class RepairTable final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<bool, bool> fields; };
    friend struct NodeFactory<RepairTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool enable_add_partitions, bool enable_drop_partitions) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(enable_add_partitions), std::move(enable_drop_partitions)}};
    }
public:
    RepairTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool enable_add_partitions() const { return fields_.get<0>(); }
    bool enable_drop_partitions() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "RepairTable"; }
    std::string arg_string(int32_t) const override { return enable_add_partitions_json() + ',' + enable_drop_partitions_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"enableAddPartitions", enable_add_partitions_json()}, {"enableDropPartitions", enable_drop_partitions_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<RepairTable>::make(access, children.at(0), enable_add_partitions(), enable_drop_partitions());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("RepairTable has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const RepairTable &>(plan);
        return enable_add_partitions() == other.enable_add_partitions() && enable_drop_partitions() == other.enable_drop_partitions();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(enable_add_partitions());
        add(enable_drop_partitions());
        return hash;
    }
private:
    std::string enable_add_partitions_json() const { return std::string(enable_add_partitions() ? "true" : "false"); }
    std::string enable_drop_partitions_json() const { return std::string(enable_drop_partitions() ? "true" : "false"); }
    PlanningFields<bool, bool> fields_;
};
class SetViewProperties final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::map<std::string, std::string>> fields; };
    friend struct NodeFactory<SetViewProperties>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::map<std::string, std::string> properties) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(properties)}};
    }
public:
    SetViewProperties(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::map<std::string, std::string> & properties() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "SetViewProperties"; }
    std::string arg_string(int32_t) const override { return properties_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"properties", properties_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<SetViewProperties>::make(access, children.at(0), properties());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("SetViewProperties has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const SetViewProperties &>(plan);
        return properties() == other.properties();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(properties().size()); for (const auto &entry_0 : properties()) { add(std::hash<std::string>{}(entry_0.first)); add(std::hash<std::string>{}(entry_0.second)); }
        return hash;
    }
private:
    std::string properties_json() const { return [&]() { std::string result = "{"; for (const auto &item_0 : properties()) { if (result.size() > 1) result += ','; result += quote_json(item_0.first) + ':' + quote_json(item_0.second); } return result + '}'; }(); }
    PlanningFields<std::map<std::string, std::string>> fields_;
};
class UnsetViewProperties final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::vector<std::string>, bool> fields; };
    friend struct NodeFactory<UnsetViewProperties>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::vector<std::string> property_keys, bool if_exists) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(property_keys), std::move(if_exists)}};
    }
public:
    UnsetViewProperties(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> & property_keys() const { return fields_.get<0>(); }
    bool if_exists() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnsetViewProperties"; }
    std::string arg_string(int32_t) const override { return property_keys_json() + ',' + if_exists_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"propertyKeys", property_keys_json()}, {"ifExists", if_exists_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<UnsetViewProperties>::make(access, children.at(0), property_keys(), if_exists());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("UnsetViewProperties has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const UnsetViewProperties &>(plan);
        return property_keys() == other.property_keys() && if_exists() == other.if_exists();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(property_keys().size()); for (const auto &entry_0 : property_keys()) { add(std::hash<std::string>{}(entry_0)); }
        add(if_exists());
        return hash;
    }
private:
    std::string property_keys_json() const { return [&]() { std::string result = "["; for (const auto &item_0 : property_keys()) { if (result.size() > 1) result += ','; result += quote_json(item_0); } return result + ']'; }(); }
    std::string if_exists_json() const { return std::string(if_exists() ? "true" : "false"); }
    PlanningFields<std::vector<std::string>, bool> fields_;
};
class SetTableSerDeProperties final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::optional<std::string>, std::optional<std::map<std::string, std::string>>, std::optional<std::map<std::string, std::string>>> fields; };
    friend struct NodeFactory<SetTableSerDeProperties>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::optional<std::string> serde_class_name, std::optional<std::map<std::string, std::string>> serde_properties, std::optional<std::map<std::string, std::string>> partition_spec) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(serde_class_name), std::move(serde_properties), std::move(partition_spec)}};
    }
public:
    SetTableSerDeProperties(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::optional<std::string> & serde_class_name() const { return fields_.get<0>(); }
    const std::optional<std::map<std::string, std::string>> & serde_properties() const { return fields_.get<1>(); }
    const std::optional<std::map<std::string, std::string>> & partition_spec() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "SetTableSerDeProperties"; }
    std::string arg_string(int32_t) const override { return serde_class_name_json() + ',' + serde_properties_json() + ',' + partition_spec_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"serdeClassName", serde_class_name_json()}, {"serdeProperties", serde_properties_json()}, {"partitionSpec", partition_spec_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<SetTableSerDeProperties>::make(access, children.at(0), serde_class_name(), serde_properties(), partition_spec());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("SetTableSerDeProperties has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const SetTableSerDeProperties &>(plan);
        return serde_class_name() == other.serde_class_name() && serde_properties() == other.serde_properties() && partition_spec() == other.partition_spec();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(serde_class_name().has_value()); if (serde_class_name()) { add(std::hash<std::string>{}((*serde_class_name()))); }
        add(serde_properties().has_value()); if (serde_properties()) { add((*serde_properties()).size()); for (const auto &entry_1 : (*serde_properties())) { add(std::hash<std::string>{}(entry_1.first)); add(std::hash<std::string>{}(entry_1.second)); } }
        add(partition_spec().has_value()); if (partition_spec()) { add((*partition_spec()).size()); for (const auto &entry_1 : (*partition_spec())) { add(std::hash<std::string>{}(entry_1.first)); add(std::hash<std::string>{}(entry_1.second)); } }
        return hash;
    }
private:
    std::string serde_class_name_json() const { return (serde_class_name().has_value() ? quote_json((*serde_class_name())) : std::string("null")); }
    std::string serde_properties_json() const { return (serde_properties().has_value() ? [&]() { std::string result = "{"; for (const auto &item_1 : (*serde_properties())) { if (result.size() > 1) result += ','; result += quote_json(item_1.first) + ':' + quote_json(item_1.second); } return result + '}'; }() : std::string("null")); }
    std::string partition_spec_json() const { return (partition_spec().has_value() ? [&]() { std::string result = "{"; for (const auto &item_1 : (*partition_spec())) { if (result.size() > 1) result += ','; result += quote_json(item_1.first) + ':' + quote_json(item_1.second); } return result + '}'; }() : std::string("null")); }
    PlanningFields<std::optional<std::string>, std::optional<std::map<std::string, std::string>>, std::optional<std::map<std::string, std::string>>> fields_;
};
class DropIndex final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::string, bool> fields; };
    friend struct NodeFactory<DropIndex>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::string index_name, bool ignore_if_not_exists) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(index_name), std::move(ignore_if_not_exists)}};
    }
public:
    DropIndex(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr table() const { return child(); }
    const std::string & index_name() const { return fields_.get<0>(); }
    bool ignore_if_not_exists() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DropIndex"; }
    std::string arg_string(int32_t) const override { return index_name_json() + ',' + ignore_if_not_exists_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0); }
    JsonFields json_fields() const override { return {{"table", child()->to_json()}, {"indexName", index_name_json()}, {"ignoreIfNotExists", ignore_if_not_exists_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<DropIndex>::make(access, children.at(0), index_name(), ignore_if_not_exists());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("DropIndex has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const DropIndex &>(plan);
        return index_name() == other.index_name() && ignore_if_not_exists() == other.ignore_if_not_exists();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(std::hash<std::string>{}(index_name()));
        add(ignore_if_not_exists());
        return hash;
    }
private:
    std::string index_name_json() const { return quote_json(index_name()); }
    std::string ignore_if_not_exists_json() const { return std::string(ignore_if_not_exists() ? "true" : "false"); }
    PlanningFields<std::string, bool> fields_;
};
class AnalyzeTable final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::map<std::string, std::optional<std::string>>, bool> fields; };
    friend struct NodeFactory<AnalyzeTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::map<std::string, std::optional<std::string>> partition_spec, bool no_scan) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(partition_spec), std::move(no_scan)}};
    }
public:
    AnalyzeTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::map<std::string, std::optional<std::string>> & partition_spec() const { return fields_.get<0>(); }
    bool no_scan() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "AnalyzeTable"; }
    std::string arg_string(int32_t) const override { return partition_spec_json() + ',' + no_scan_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"partitionSpec", partition_spec_json()}, {"noScan", no_scan_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<AnalyzeTable>::make(access, children.at(0), partition_spec(), no_scan());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AnalyzeTable has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const AnalyzeTable &>(plan);
        return partition_spec() == other.partition_spec() && no_scan() == other.no_scan();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(partition_spec().size()); for (const auto &entry_0 : partition_spec()) { add(std::hash<std::string>{}(entry_0.first)); add(entry_0.second.has_value()); if (entry_0.second) { add(std::hash<std::string>{}((*entry_0.second))); } }
        add(no_scan());
        return hash;
    }
private:
    std::string partition_spec_json() const { return [&]() { std::string result = "{"; for (const auto &item_0 : partition_spec()) { if (result.size() > 1) result += ','; result += quote_json(item_0.first) + ':' + (item_0.second.has_value() ? quote_json((*item_0.second)) : std::string("null")); } return result + '}'; }(); }
    std::string no_scan_json() const { return std::string(no_scan() ? "true" : "false"); }
    PlanningFields<std::map<std::string, std::optional<std::string>>, bool> fields_;
};
class AnalyzeTables final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<bool> fields; };
    friend struct NodeFactory<AnalyzeTables>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool no_scan) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(no_scan)}};
    }
public:
    AnalyzeTables(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr namespace_plan() const { return child(); }
    bool no_scan() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "AnalyzeTables"; }
    std::string arg_string(int32_t) const override { return no_scan_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0); }
    JsonFields json_fields() const override { return {{"namespace", child()->to_json()}, {"noScan", no_scan_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<AnalyzeTables>::make(access, children.at(0), no_scan());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AnalyzeTables has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const AnalyzeTables &>(plan);
        return no_scan() == other.no_scan();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(no_scan());
        return hash;
    }
private:
    std::string no_scan_json() const { return std::string(no_scan() ? "true" : "false"); }
    PlanningFields<bool> fields_;
};
class AnalyzeColumn final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::optional<std::vector<std::string>>, bool> fields; };
    friend struct NodeFactory<AnalyzeColumn>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::optional<std::vector<std::string>> column_names, bool all_columns) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        if (column_names.has_value() == all_columns)
            throw std::invalid_argument("Parameter `columnNames` or `allColumns` are mutually exclusive. Only one of them should be specified.");
        return {std::move(origin), std::move(children), {std::move(column_names), std::move(all_columns)}};
    }
public:
    AnalyzeColumn(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::optional<std::vector<std::string>> & column_names() const { return fields_.get<0>(); }
    bool all_columns() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "AnalyzeColumn"; }
    std::string arg_string(int32_t) const override { return column_names_json() + ',' + all_columns_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"columnNames", column_names_json()}, {"allColumns", all_columns_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<AnalyzeColumn>::make(access, children.at(0), column_names(), all_columns());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AnalyzeColumn has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const AnalyzeColumn &>(plan);
        return column_names() == other.column_names() && all_columns() == other.all_columns();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(column_names().has_value()); if (column_names()) { add((*column_names()).size()); for (const auto &entry_1 : (*column_names())) { add(std::hash<std::string>{}(entry_1)); } }
        add(all_columns());
        return hash;
    }
private:
    std::string column_names_json() const { return (column_names().has_value() ? [&]() { std::string result = "["; for (const auto &item_1 : (*column_names())) { if (result.size() > 1) result += ','; result += quote_json(item_1); } return result + ']'; }() : std::string("null")); }
    std::string all_columns_json() const { return std::string(all_columns() ? "true" : "false"); }
    PlanningFields<std::optional<std::vector<std::string>>, bool> fields_;
};
} // namespace lemo::catalyst
