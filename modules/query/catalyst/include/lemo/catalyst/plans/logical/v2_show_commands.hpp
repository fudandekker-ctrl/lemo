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
#include "lemo/catalyst/expressions/named_expression.hpp"

namespace lemo::catalyst {
struct ShowTablesUtils {
    static LogicalPlan::Attributes get_output_attrs() {
        auto access = CurrentAccess::get();
        return {NodeFactory<AttributeReference>::make(access, "namespace", duckdb::LogicalType::VARCHAR, false),
            NodeFactory<AttributeReference>::make(access, "tableName", duckdb::LogicalType::VARCHAR, false),
            NodeFactory<AttributeReference>::make(access, "isTemporary", duckdb::LogicalType::BOOLEAN, false),
            NodeFactory<AttributeReference>::make(access, "information", duckdb::LogicalType::VARCHAR, false)};
    }
};
class ShowTablesExtended final : public UnaryCommand {
public:
    static Attributes get_output_attrs() { return ShowTablesUtils::get_output_attrs(); }
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::string, StoredOutput> fields; };
    friend struct NodeFactory<ShowTablesExtended>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::string pattern, Attributes output = get_output_attrs()) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        StoredOutput stored;
        stored.reserve(output.size());
        for (const auto &attribute : output) {
            if (!attribute) throw std::invalid_argument("null command output Attribute");
            stored.push_back(access.member(attribute));
        }
        return {std::move(origin), std::move(children), {std::move(pattern), std::move(stored)}};
    }
public:
    ShowTablesExtended(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr namespace_plan() const { return child(); }
    const std::string & pattern() const { return fields_.get<0>(); }
    Attributes output() const override {
        auto access = CurrentAccess::get();
        Attributes result;
        for (const auto &attribute : fields_.get<1>()) result.push_back(access.local(attribute));
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ShowTablesExtended"; }
    std::string arg_string(int32_t) const override { return pattern_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0) + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"namespace", child()->to_json()}, {"pattern", pattern_json()}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ShowTablesExtended>::make(access, children.at(0), pattern(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expression : expressions) {
            auto attribute = access.cast<const Attribute>(expression);
            if (!attribute) throw std::invalid_argument("command output must contain Attributes");
            attrs.push_back(std::move(attribute));
        }
        return NodeFactory<ShowTablesExtended>::make(access, child(), pattern(), std::move(attrs));
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowTablesExtended &>(plan);
        if (!(pattern() == other.pattern())) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(std::hash<std::string>{}(pattern()));
        for (const auto &attribute : output()) add(attribute->hash_code());
        return hash;
    }
private:
    std::string pattern_json() const { return quote_json(pattern()); }
    std::string output_json() const { std::string result = "["; for (const auto &attribute : output()) { if (result.size() > 1) result += ','; result += attribute->to_json(); } return result + ']'; }
    PlanningFields<std::string, StoredOutput> fields_;
};
class ShowViews final : public UnaryCommand {
public:
    static Attributes get_output_attrs() {
        auto access = CurrentAccess::get();
        return {NodeFactory<AttributeReference>::make(access, "namespace", duckdb::LogicalType::VARCHAR, false),
            NodeFactory<AttributeReference>::make(access, "viewName", duckdb::LogicalType::VARCHAR, false),
            NodeFactory<AttributeReference>::make(access, "isTemporary", duckdb::LogicalType::BOOLEAN, false)};
    }
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::optional<std::string>, StoredOutput> fields; };
    friend struct NodeFactory<ShowViews>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::optional<std::string> pattern, Attributes output = get_output_attrs()) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        StoredOutput stored;
        stored.reserve(output.size());
        for (const auto &attribute : output) {
            if (!attribute) throw std::invalid_argument("null command output Attribute");
            stored.push_back(access.member(attribute));
        }
        return {std::move(origin), std::move(children), {std::move(pattern), std::move(stored)}};
    }
public:
    ShowViews(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr namespace_plan() const { return child(); }
    const std::optional<std::string> & pattern() const { return fields_.get<0>(); }
    Attributes output() const override {
        auto access = CurrentAccess::get();
        Attributes result;
        for (const auto &attribute : fields_.get<1>()) result.push_back(access.local(attribute));
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ShowViews"; }
    std::string arg_string(int32_t) const override { return pattern_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0) + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"namespace", child()->to_json()}, {"pattern", pattern_json()}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ShowViews>::make(access, children.at(0), pattern(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expression : expressions) {
            auto attribute = access.cast<const Attribute>(expression);
            if (!attribute) throw std::invalid_argument("command output must contain Attributes");
            attrs.push_back(std::move(attribute));
        }
        return NodeFactory<ShowViews>::make(access, child(), pattern(), std::move(attrs));
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowViews &>(plan);
        if (!(pattern() == other.pattern())) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(pattern().has_value()); if (pattern()) { add(std::hash<std::string>{}((*pattern()))); }
        for (const auto &attribute : output()) add(attribute->hash_code());
        return hash;
    }
private:
    std::string pattern_json() const { return (pattern().has_value() ? quote_json((*pattern())) : std::string("null")); }
    std::string output_json() const { std::string result = "["; for (const auto &attribute : output()) { if (result.size() > 1) result += ','; result += attribute->to_json(); } return result + ']'; }
    PlanningFields<std::optional<std::string>, StoredOutput> fields_;
};
class ShowFunctions final : public UnaryCommand {
public:
    static Attributes get_output_attrs() {
        auto access = CurrentAccess::get();
        return {NodeFactory<AttributeReference>::make(access, "function", duckdb::LogicalType::VARCHAR, false)};
    }
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<bool, bool, std::optional<std::string>, StoredOutput> fields; };
    friend struct NodeFactory<ShowFunctions>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool user_scope, bool system_scope, std::optional<std::string> pattern, Attributes output = get_output_attrs()) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        StoredOutput stored;
        stored.reserve(output.size());
        for (const auto &attribute : output) {
            if (!attribute) throw std::invalid_argument("null command output Attribute");
            stored.push_back(access.member(attribute));
        }
        return {std::move(origin), std::move(children), {std::move(user_scope), std::move(system_scope), std::move(pattern), std::move(stored)}};
    }
public:
    ShowFunctions(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr namespace_plan() const { return child(); }
    bool user_scope() const { return fields_.get<0>(); }
    bool system_scope() const { return fields_.get<1>(); }
    const std::optional<std::string> & pattern() const { return fields_.get<2>(); }
    Attributes output() const override {
        auto access = CurrentAccess::get();
        Attributes result;
        for (const auto &attribute : fields_.get<3>()) result.push_back(access.local(attribute));
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ShowFunctions"; }
    std::string arg_string(int32_t) const override { return user_scope_json() + ',' + system_scope_json() + ',' + pattern_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0) + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"namespace", child()->to_json()}, {"userScope", user_scope_json()}, {"systemScope", system_scope_json()}, {"pattern", pattern_json()}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ShowFunctions>::make(access, children.at(0), user_scope(), system_scope(), pattern(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expression : expressions) {
            auto attribute = access.cast<const Attribute>(expression);
            if (!attribute) throw std::invalid_argument("command output must contain Attributes");
            attrs.push_back(std::move(attribute));
        }
        return NodeFactory<ShowFunctions>::make(access, child(), user_scope(), system_scope(), pattern(), std::move(attrs));
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowFunctions &>(plan);
        if (!(user_scope() == other.user_scope() && system_scope() == other.system_scope() && pattern() == other.pattern())) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(user_scope());
        add(system_scope());
        add(pattern().has_value()); if (pattern()) { add(std::hash<std::string>{}((*pattern()))); }
        for (const auto &attribute : output()) add(attribute->hash_code());
        return hash;
    }
private:
    std::string user_scope_json() const { return std::string(user_scope() ? "true" : "false"); }
    std::string system_scope_json() const { return std::string(system_scope() ? "true" : "false"); }
    std::string pattern_json() const { return (pattern().has_value() ? quote_json((*pattern())) : std::string("null")); }
    std::string output_json() const { std::string result = "["; for (const auto &attribute : output()) { if (result.size() > 1) result += ','; result += attribute->to_json(); } return result + ']'; }
    PlanningFields<bool, bool, std::optional<std::string>, StoredOutput> fields_;
};
class ShowCreateTable final : public UnaryCommand {
public:
    static Attributes get_output_attrs() {
        auto access = CurrentAccess::get();
        return {NodeFactory<AttributeReference>::make(access, "createtab_stmt", duckdb::LogicalType::VARCHAR, false)};
    }
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<bool, StoredOutput> fields; };
    friend struct NodeFactory<ShowCreateTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool as_serde = false, Attributes output = get_output_attrs()) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        StoredOutput stored;
        stored.reserve(output.size());
        for (const auto &attribute : output) {
            if (!attribute) throw std::invalid_argument("null command output Attribute");
            stored.push_back(access.member(attribute));
        }
        return {std::move(origin), std::move(children), {std::move(as_serde), std::move(stored)}};
    }
public:
    ShowCreateTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool as_serde() const { return fields_.get<0>(); }
    Attributes output() const override {
        auto access = CurrentAccess::get();
        Attributes result;
        for (const auto &attribute : fields_.get<1>()) result.push_back(access.local(attribute));
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ShowCreateTable"; }
    std::string arg_string(int32_t) const override { return as_serde_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0) + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"asSerde", as_serde_json()}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ShowCreateTable>::make(access, children.at(0), as_serde(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expression : expressions) {
            auto attribute = access.cast<const Attribute>(expression);
            if (!attribute) throw std::invalid_argument("command output must contain Attributes");
            attrs.push_back(std::move(attribute));
        }
        return NodeFactory<ShowCreateTable>::make(access, child(), as_serde(), std::move(attrs));
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowCreateTable &>(plan);
        if (!(as_serde() == other.as_serde())) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(as_serde());
        for (const auto &attribute : output()) add(attribute->hash_code());
        return hash;
    }
private:
    std::string as_serde_json() const { return std::string(as_serde() ? "true" : "false"); }
    std::string output_json() const { std::string result = "["; for (const auto &attribute : output()) { if (result.size() > 1) result += ','; result += attribute->to_json(); } return result + ']'; }
    PlanningFields<bool, StoredOutput> fields_;
};
class ShowColumns final : public UnaryCommand {
public:
    static Attributes get_output_attrs() {
        auto access = CurrentAccess::get();
        return {NodeFactory<AttributeReference>::make(access, "col_name", duckdb::LogicalType::VARCHAR, false)};
    }
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::optional<std::vector<std::string>>, StoredOutput> fields; };
    friend struct NodeFactory<ShowColumns>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::optional<std::vector<std::string>> namespace_parts, Attributes output = get_output_attrs()) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        StoredOutput stored;
        stored.reserve(output.size());
        for (const auto &attribute : output) {
            if (!attribute) throw std::invalid_argument("null command output Attribute");
            stored.push_back(access.member(attribute));
        }
        return {std::move(origin), std::move(children), {std::move(namespace_parts), std::move(stored)}};
    }
public:
    ShowColumns(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::optional<std::vector<std::string>> & namespace_parts() const { return fields_.get<0>(); }
    Attributes output() const override {
        auto access = CurrentAccess::get();
        Attributes result;
        for (const auto &attribute : fields_.get<1>()) result.push_back(access.local(attribute));
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ShowColumns"; }
    std::string arg_string(int32_t) const override { return namespace_parts_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0) + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"namespace", namespace_parts_json()}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ShowColumns>::make(access, children.at(0), namespace_parts(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expression : expressions) {
            auto attribute = access.cast<const Attribute>(expression);
            if (!attribute) throw std::invalid_argument("command output must contain Attributes");
            attrs.push_back(std::move(attribute));
        }
        return NodeFactory<ShowColumns>::make(access, child(), namespace_parts(), std::move(attrs));
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowColumns &>(plan);
        if (!(namespace_parts() == other.namespace_parts())) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(namespace_parts().has_value()); if (namespace_parts()) { add((*namespace_parts()).size()); for (const auto &entry_1 : (*namespace_parts())) { add(std::hash<std::string>{}(entry_1)); } }
        for (const auto &attribute : output()) add(attribute->hash_code());
        return hash;
    }
private:
    std::string namespace_parts_json() const { return (namespace_parts().has_value() ? [&]() { std::string result = "["; for (const auto &item_1 : (*namespace_parts())) { if (result.size() > 1) result += ','; result += quote_json(item_1); } return result + ']'; }() : std::string("null")); }
    std::string output_json() const { std::string result = "["; for (const auto &attribute : output()) { if (result.size() > 1) result += ','; result += attribute->to_json(); } return result + ']'; }
    PlanningFields<std::optional<std::vector<std::string>>, StoredOutput> fields_;
};
} // namespace lemo::catalyst
