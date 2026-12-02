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
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/catalog/catalog_table.hpp"
namespace lemo::catalyst {
// Source v2Commands.scala:1382-1384 self-type metadata, not a second plan root.
class CreateTempView {
public:
    virtual ~CreateTempView() = default;
    virtual const std::optional<std::string> &collation() const = 0;
};

namespace view_command_detail {
inline std::string schema_mode_json(ViewSchemaMode mode) {
    switch (mode) {
    case ViewSchemaMode::Binding: return AnyTreeNode::quote_json("BINDING");
    case ViewSchemaMode::Compensation: return AnyTreeNode::quote_json("COMPENSATION");
    case ViewSchemaMode::TypeEvolution: return AnyTreeNode::quote_json("TYPE EVOLUTION");
    case ViewSchemaMode::Unsupported: return AnyTreeNode::quote_json("UNSUPPORTED");
    case ViewSchemaMode::Evolution: return AnyTreeNode::quote_json("EVOLUTION");
    }
    throw std::invalid_argument("unknown view schema mode");
}
}
class AlterViewAs final : public CTEInChildren<BinaryCommand> {
private:
    using Base = CTEInChildren<BinaryCommand>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Command>::PreparedChildren children; std::tuple<std::string> fields; };
    friend struct NodeFactory<AlterViewAs>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::string original_text, Ptr query) {
        Children raw_children{std::move(child), std::move(query)};
        auto origin = capture_origin();
        auto children = BinaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(original_text)}};
    }
public:
    AlterViewAs(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr child() const { return left(); }
    const std::string &original_text() const { return fields_.get<0>(); }
    Ptr query() const { return right(); }
    Ptr with_cte_defs(const WithCTE::Definitions &definitions) const override {
        auto access = CurrentAccess::get();
        return with_new_children({child(), NodeFactory<WithCTE>::make(access, query(), definitions)});
    }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "AlterViewAs"; }
    std::string arg_string(int32_t) const override { return quote_json(original_text()); }
    std::string code_arguments() const override { return child()->as_code() + ',' + quote_json(original_text()) + ',' + query()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"originalText", quote_json(original_text())}, {"query", query()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<AlterViewAs>::make(access, children.at(0), original_text(), children.at(1));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterViewAs has no expression fields");
        return copy_with_children({child(), query()});
    }
    bool same_parameters(const LogicalPlan &plan) const override { return original_text() == static_cast<const AlterViewAs &>(plan).original_text(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(original_text()); }
private:
    PlanningFields<std::string> fields_;
};
class AlterViewSchemaBinding final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<ViewSchemaMode> fields; };
    friend struct NodeFactory<AlterViewSchemaBinding>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, ViewSchemaMode view_schema_mode) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {view_schema_mode}};
    }
public:
    AlterViewSchemaBinding(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    ViewSchemaMode view_schema_mode() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "AlterViewSchemaBinding"; }
    std::string arg_string(int32_t) const override { return view_command_detail::schema_mode_json(view_schema_mode()); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"viewSchemaMode", arg_string(0)}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<AlterViewSchemaBinding>::make(access, children.at(0), view_schema_mode());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterViewSchemaBinding has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override { return view_schema_mode() == static_cast<const AlterViewSchemaBinding &>(plan).view_schema_mode(); }
    size_t parameter_hash() const override { return static_cast<size_t>(view_schema_mode()); }
private:
    PlanningFields<ViewSchemaMode> fields_;
};
class CreateView final : public CTEInChildren<BinaryCommand> {
public:
    using UserSpecifiedColumns = std::vector<std::pair<std::string, std::optional<std::string>>>;
    using Properties = std::map<std::string, std::string>;
private:
    using Base = CTEInChildren<BinaryCommand>;
    struct GCArgs {
        PreparedOrigin origin;
        BinaryLike<Command>::PreparedChildren children;
        std::tuple<UserSpecifiedColumns, std::optional<std::string>, std::optional<std::string>, Properties,
            std::optional<std::string>, bool, bool, ViewSchemaMode> fields;
    };
    friend struct NodeFactory<CreateView>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, UserSpecifiedColumns user_specified_columns,
            std::optional<std::string> comment, std::optional<std::string> collation, Properties properties,
            std::optional<std::string> original_text, Ptr query, bool allow_existing, bool replace, ViewSchemaMode view_schema_mode) {
        Children raw_children{std::move(child), std::move(query)};
        auto origin = capture_origin();
        auto children = BinaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(user_specified_columns), std::move(comment),
            std::move(collation), std::move(properties), std::move(original_text), allow_existing, replace, view_schema_mode}};
    }
public:
    CreateView(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr child() const { return left(); }
    const UserSpecifiedColumns &user_specified_columns() const { return fields_.get<0>(); }
    const std::optional<std::string> &comment() const { return fields_.get<1>(); }
    const std::optional<std::string> &collation() const { return fields_.get<2>(); }
    const Properties &properties() const { return fields_.get<3>(); }
    const std::optional<std::string> &original_text() const { return fields_.get<4>(); }
    Ptr query() const { return right(); }
    bool allow_existing() const { return fields_.get<5>(); }
    bool replace() const { return fields_.get<6>(); }
    ViewSchemaMode view_schema_mode() const { return fields_.get<7>(); }
    Ptr with_cte_defs(const WithCTE::Definitions &definitions) const override {
        auto access = CurrentAccess::get();
        return with_new_children({child(), NodeFactory<WithCTE>::make(access, query(), definitions)});
    }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "CreateView"; }
    std::string arg_string(int32_t) const override {
        return columns_json() + ',' + optional_json(comment()) + ',' + optional_json(collation()) + ',' + properties_json() + ',' +
            optional_json(original_text()) + ',' + (allow_existing() ? "true" : "false") + ',' + (replace() ? "true" : "false") + ',' +
            view_command_detail::schema_mode_json(view_schema_mode());
    }
    std::string code_arguments() const override {
        return child()->as_code() + ',' + columns_json() + ',' + optional_json(comment()) + ',' + optional_json(collation()) + ',' +
            properties_json() + ',' + optional_json(original_text()) + ',' + query()->as_code() + ',' +
            (allow_existing() ? "true" : "false") + ',' + (replace() ? "true" : "false") + ',' + view_command_detail::schema_mode_json(view_schema_mode());
    }
    JsonFields json_fields() const override {
        return {{"child", child()->to_json()}, {"userSpecifiedColumns", columns_json()}, {"comment", optional_json(comment())},
            {"collation", optional_json(collation())}, {"properties", properties_json()}, {"originalText", optional_json(original_text())},
            {"query", query()->to_json()}, {"allowExisting", allow_existing() ? "true" : "false"}, {"replace", replace() ? "true" : "false"},
            {"viewSchemaMode", view_command_detail::schema_mode_json(view_schema_mode())}};
    }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<CreateView>::make(access, children.at(0), user_specified_columns(), comment(), collation(), properties(),
            original_text(), children.at(1), allow_existing(), replace(), view_schema_mode());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CreateView has no expression fields");
        return copy_with_children({child(), query()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const CreateView &>(plan);
        return user_specified_columns() == other.user_specified_columns() && comment() == other.comment() && collation() == other.collation() &&
            properties() == other.properties() && original_text() == other.original_text() && allow_existing() == other.allow_existing() &&
            replace() == other.replace() && view_schema_mode() == other.view_schema_mode();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        const auto add_optional = [&](const std::optional<std::string> &value) { add(value.has_value()); if (value) add(std::hash<std::string>{}(*value)); };
        add(user_specified_columns().size());
        for (const auto &column : user_specified_columns()) { add(std::hash<std::string>{}(column.first)); add_optional(column.second); }
        add_optional(comment()); add_optional(collation());
        for (const auto &property : properties()) { add(std::hash<std::string>{}(property.first)); add(std::hash<std::string>{}(property.second)); }
        add_optional(original_text()); add(allow_existing()); add(replace()); add(static_cast<size_t>(view_schema_mode()));
        return hash;
    }
private:
    static std::string optional_json(const std::optional<std::string> &value) { return value ? quote_json(*value) : "null"; }
    std::string columns_json() const {
        std::string result = "[";
        for (const auto &column : user_specified_columns()) {
            if (result.size() > 1) result += ',';
            result += '[' + quote_json(column.first) + ',' + optional_json(column.second) + ']';
        }
        return result + ']';
    }
    std::string properties_json() const {
        std::string result = "{";
        for (const auto &property : properties()) { if (result.size() > 1) result += ','; result += quote_json(property.first) + ':' + quote_json(property.second); }
        return result + '}';
    }
    PlanningFields<UserSpecifiedColumns, std::optional<std::string>, std::optional<std::string>, Properties,
        std::optional<std::string>, bool, bool, ViewSchemaMode> fields_;
};
} // namespace lemo::catalyst
