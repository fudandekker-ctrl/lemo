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
// Fixed v2Commands.scala: catalog command declarations only. No run/catalog I/O.
class CreateNamespace final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<bool, std::map<std::string, std::string>> fields; };
    friend struct NodeFactory<CreateNamespace>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool if_not_exists, std::map<std::string, std::string> properties) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {if_not_exists, std::move(properties)}};
    }
public:
    CreateNamespace(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr name() const { return child(); }
    bool if_not_exists() const { return fields_.get<0>(); }
    const std::map<std::string, std::string> &properties() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "CreateNamespace"; }
    std::string arg_string(int32_t) const override { return std::string{} + (if_not_exists() ? "true" : "false") + ',' + properties_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + (if_not_exists() ? "true" : "false") + ',' + properties_json(); }
    JsonFields json_fields() const override { return {{"name", child()->to_json()}, {"ifNotExists", if_not_exists() ? "true" : "false"}, {"properties", properties_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<CreateNamespace>::make(access, children.at(0), if_not_exists(), properties());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CreateNamespace has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const CreateNamespace &>(plan);
        return if_not_exists() == other.if_not_exists() && properties() == other.properties();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(if_not_exists());
        for (const auto &entry : properties()) { add(std::hash<std::string>{}(entry.first)); add(std::hash<std::string>{}(entry.second)); }
        return hash;
    }
private:
    std::string properties_json() const {
        std::string result = "{";
        for (const auto &entry : properties()) { if (result.size() > 1) result += ','; result += quote_json(entry.first) + ':' + quote_json(entry.second); }
        return result + '}';
    }
    PlanningFields<bool, std::map<std::string, std::string>> fields_;
};
class DropNamespace final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<bool, bool> fields; };
    friend struct NodeFactory<DropNamespace>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool if_exists, bool cascade) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {if_exists, cascade}};
    }
public:
    DropNamespace(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr namespace_plan() const { return child(); }
    bool if_exists() const { return fields_.get<0>(); }
    bool cascade() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DropNamespace"; }
    std::string arg_string(int32_t) const override { return std::string{} + (if_exists() ? "true" : "false") + ',' + (cascade() ? "true" : "false"); }
    std::string code_arguments() const override { return child()->as_code() + ',' + (if_exists() ? "true" : "false") + ',' + (cascade() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"namespace", child()->to_json()}, {"ifExists", if_exists() ? "true" : "false"}, {"cascade", cascade() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<DropNamespace>::make(access, children.at(0), if_exists(), cascade());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("DropNamespace has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const DropNamespace &>(plan);
        return if_exists() == other.if_exists() && cascade() == other.cascade();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(if_exists());
        add(cascade());
        return hash;
    }
private:

    PlanningFields<bool, bool> fields_;
};
class SetNamespaceProperties final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::map<std::string, std::string>> fields; };
    friend struct NodeFactory<SetNamespaceProperties>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::map<std::string, std::string> properties) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(properties)}};
    }
public:
    SetNamespaceProperties(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr namespace_plan() const { return child(); }
    const std::map<std::string, std::string> &properties() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "SetNamespaceProperties"; }
    std::string arg_string(int32_t) const override { return properties_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + properties_json(); }
    JsonFields json_fields() const override { return {{"namespace", child()->to_json()}, {"properties", properties_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<SetNamespaceProperties>::make(access, children.at(0), properties());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("SetNamespaceProperties has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const SetNamespaceProperties &>(plan);
        return properties() == other.properties();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        for (const auto &entry : properties()) { add(std::hash<std::string>{}(entry.first)); add(std::hash<std::string>{}(entry.second)); }
        return hash;
    }
private:
    std::string properties_json() const {
        std::string result = "{";
        for (const auto &entry : properties()) { if (result.size() > 1) result += ','; result += quote_json(entry.first) + ':' + quote_json(entry.second); }
        return result + '}';
    }
    PlanningFields<std::map<std::string, std::string>> fields_;
};
class SetNamespaceLocation final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::string> fields; };
    friend struct NodeFactory<SetNamespaceLocation>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::string location) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(location)}};
    }
public:
    SetNamespaceLocation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr namespace_plan() const { return child(); }
    const std::string &location() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "SetNamespaceLocation"; }
    std::string arg_string(int32_t) const override { return quote_json(location()); }
    std::string code_arguments() const override { return child()->as_code() + ',' + quote_json(location()); }
    JsonFields json_fields() const override { return {{"namespace", child()->to_json()}, {"location", quote_json(location())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<SetNamespaceLocation>::make(access, children.at(0), location());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("SetNamespaceLocation has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const SetNamespaceLocation &>(plan);
        return location() == other.location();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(std::hash<std::string>{}(location()));
        return hash;
    }
private:

    PlanningFields<std::string> fields_;
};
class CommentOnNamespace final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::string> fields; };
    friend struct NodeFactory<CommentOnNamespace>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::string comment) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(comment)}};
    }
public:
    CommentOnNamespace(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &comment() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "CommentOnNamespace"; }
    std::string arg_string(int32_t) const override { return quote_json(comment()); }
    std::string code_arguments() const override { return child()->as_code() + ',' + quote_json(comment()); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"comment", quote_json(comment())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<CommentOnNamespace>::make(access, children.at(0), comment());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CommentOnNamespace has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const CommentOnNamespace &>(plan);
        return comment() == other.comment();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(std::hash<std::string>{}(comment()));
        return hash;
    }
private:

    PlanningFields<std::string> fields_;
};
class SetCatalogAndNamespace final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<> fields; };
    friend struct NodeFactory<SetCatalogAndNamespace>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {}};
    }
public:
    SetCatalogAndNamespace(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}

    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "SetCatalogAndNamespace"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<SetCatalogAndNamespace>::make(access, children.at(0));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("SetCatalogAndNamespace has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &) const override {
        return true;
    }
    size_t parameter_hash() const override {
        return 0;
    }
private:

    PlanningFields<> fields_;
};
class RefreshTable final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<> fields; };
    friend struct NodeFactory<RefreshTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {}};
    }
public:
    RefreshTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}

    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "RefreshTable"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<RefreshTable>::make(access, children.at(0));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("RefreshTable has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &) const override {
        return true;
    }
    size_t parameter_hash() const override {
        return 0;
    }
private:

    PlanningFields<> fields_;
};
class RefreshFunction final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<> fields; };
    friend struct NodeFactory<RefreshFunction>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {}};
    }
public:
    RefreshFunction(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}

    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "RefreshFunction"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<RefreshFunction>::make(access, children.at(0));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("RefreshFunction has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &) const override {
        return true;
    }
    size_t parameter_hash() const override {
        return 0;
    }
private:

    PlanningFields<> fields_;
};
class DropTable final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<bool, bool> fields; };
    friend struct NodeFactory<DropTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool if_exists, bool purge) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {if_exists, purge}};
    }
public:
    DropTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool if_exists() const { return fields_.get<0>(); }
    bool purge() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DropTable"; }
    std::string arg_string(int32_t) const override { return std::string{} + (if_exists() ? "true" : "false") + ',' + (purge() ? "true" : "false"); }
    std::string code_arguments() const override { return child()->as_code() + ',' + (if_exists() ? "true" : "false") + ',' + (purge() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"ifExists", if_exists() ? "true" : "false"}, {"purge", purge() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<DropTable>::make(access, children.at(0), if_exists(), purge());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("DropTable has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const DropTable &>(plan);
        return if_exists() == other.if_exists() && purge() == other.purge();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(if_exists());
        add(purge());
        return hash;
    }
private:

    PlanningFields<bool, bool> fields_;
};
class RenameTable final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::vector<std::string>, bool> fields; };
    friend struct NodeFactory<RenameTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::vector<std::string> new_name, bool is_view) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(new_name), is_view}};
    }
public:
    RenameTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &new_name() const { return fields_.get<0>(); }
    bool is_view() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "RenameTable"; }
    std::string arg_string(int32_t) const override { return new_name_json() + ',' + (is_view() ? "true" : "false"); }
    std::string code_arguments() const override { return child()->as_code() + ',' + new_name_json() + ',' + (is_view() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"newName", new_name_json()}, {"isView", is_view() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<RenameTable>::make(access, children.at(0), new_name(), is_view());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("RenameTable has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const RenameTable &>(plan);
        return new_name() == other.new_name() && is_view() == other.is_view();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        for (const auto &part : new_name()) add(std::hash<std::string>{}(part));
        add(is_view());
        return hash;
    }
private:
    std::string new_name_json() const {
        std::string result = "[";
        for (const auto &part : new_name()) { if (result.size() > 1) result += ','; result += quote_json(part); }
        return result + ']';
    }
    PlanningFields<std::vector<std::string>, bool> fields_;
};
} // namespace lemo::catalyst
