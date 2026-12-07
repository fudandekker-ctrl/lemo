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
#include "lemo/execution/command/command_string_result.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/common/string_util.hpp>
#include "lemo/catalyst/function_identifier.hpp"
#include "lemo/catalyst/catalog/function_resources.hpp"
#include "lemo/catalyst/expressions/expression_info.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
namespace lemo::execution::command {
namespace function_description_detail {
using IdentifierFields = std::tuple<std::string, std::optional<std::string>, std::optional<std::string>>;
using ResourceFields = std::vector<std::pair<catalyst::FunctionResourceType, std::u16string>>;
inline IdentifierFields store_identifier(catalyst::FunctionIdentifier id) {
    (void)catalyst::FunctionIdentifier(id.func_name, id.database, id.catalog);
    return {std::move(id.func_name), std::move(id.database), std::move(id.catalog)};
}
inline catalyst::FunctionIdentifier identifier(const IdentifierFields &id) { return catalyst::FunctionIdentifier(std::get<0>(id), std::get<1>(id), std::get<2>(id)); }
inline size_t identifier_hash(const IdentifierFields &id) {
    size_t hash = std::hash<std::string>{}(std::get<0>(id));
    const auto add = [&](const std::optional<std::string> &text) { hash ^= text.has_value() + (hash << 6) + (hash >> 2); if (text) hash ^= std::hash<std::string>{}(*text) + (hash << 6) + (hash >> 2); };
    add(std::get<1>(id)); add(std::get<2>(id)); return hash;
}
inline std::string option_json(const std::optional<std::string> &text) { return text ? catalyst::AnyTreeNode::quote_json(*text) : "null"; }
inline std::string identifier_json(const IdentifierFields &id) {
    return "{\"funcName\":" + catalyst::AnyTreeNode::quote_json(std::get<0>(id)) + ",\"database\":" + option_json(std::get<1>(id)) + ",\"catalog\":" + option_json(std::get<2>(id)) + '}';
}
inline ResourceFields store_resources(std::vector<catalyst::FunctionResource> resources) {
    ResourceFields stored;
    for (auto &resource : resources) {
        (void)catalyst::function_resource_type_name(resource.resource_type);
        stored.emplace_back(resource.resource_type, std::move(resource.uri));
    }
    return stored;
}
inline std::vector<catalyst::FunctionResource> resources(const ResourceFields &stored) {
    std::vector<catalyst::FunctionResource> result;
    for (const auto &resource : stored) result.push_back({resource.first, resource.second});
    return result;
}
inline std::string resources_json(const ResourceFields &resources) {
    constexpr char hex[] = "0123456789abcdef";
    std::string result = "[";
    for (const auto &resource : resources) {
        if (result.size() > 1) result += ',';
        std::string uri = "\"";
        for (uint16_t unit : resource.second) {
            uri += "\\u";
            for (int shift = 12; shift >= 0; shift -= 4) uri += hex[(unit >> shift) & 15];
        }
        uri += '\"';
        result += "{\"resourceType\":" + catalyst::AnyTreeNode::quote_json(catalyst::function_resource_type_name(resource.first)) + ",\"uri\":" + uri + '}';
    }
    return result + ']';
}
}
class CreateFunctionCommand final : public LeafRunnableCommand {
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<function_description_detail::IdentifierFields, std::string, function_description_detail::ResourceFields, bool, bool, bool> fields; };
    friend struct catalyst::NodeFactory<CreateFunctionCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::FunctionIdentifier identifier, std::string function_class_name, std::vector<catalyst::FunctionResource> resources, bool is_temp, bool ignore_if_exists, bool replace) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {function_description_detail::store_identifier(std::move(identifier)), std::move(function_class_name), function_description_detail::store_resources(std::move(resources)), is_temp, ignore_if_exists, replace}};
    }
public:
    CreateFunctionCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::FunctionIdentifier identifier() const { return function_description_detail::identifier(fields_.get<0>()); }
    const std::string & function_class_name() const { return fields_.get<1>(); }
    std::vector<catalyst::FunctionResource> resources() const { return function_description_detail::resources(fields_.get<2>()); }
    bool is_temp() const { return fields_.get<3>(); }
    bool ignore_if_exists() const { return fields_.get<4>(); }
    bool replace() const { return fields_.get<5>(); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("CreateFunctionCommand LP has no enabled function consumer"); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "CreateFunctionCommand"; }
    std::string arg_string(int32_t) const override { return function_description_detail::identifier_json(fields_.get<0>()); }
    std::string code_arguments() const override {
        return arg_string(0) + ',' + quote_json(function_class_name()) + ',' + function_description_detail::resources_json(fields_.get<2>()) + ',' +
            (is_temp() ? "true" : "false") + ',' + (ignore_if_exists() ? "true" : "false") + ',' + (replace() ? "true" : "false");
    }
    JsonFields json_fields() const override { return {{"identifier", function_description_detail::identifier_json(fields_.get<0>())}, {"className", quote_json(function_class_name())}, {"resources", function_description_detail::resources_json(fields_.get<2>())}, {"isTemp", is_temp() ? "true" : "false"}, {"ignoreIfExists", ignore_if_exists() ? "true" : "false"}, {"replace", replace() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CreateFunctionCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<CreateFunctionCommand>::make(access, identifier(), function_class_name(), resources(), is_temp(), ignore_if_exists(), replace());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CreateFunctionCommand has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override { return fields_.get<0>() == static_cast<const CreateFunctionCommand &>(plan).fields_.get<0>() && fields_.get<1>() == static_cast<const CreateFunctionCommand &>(plan).fields_.get<1>() && fields_.get<2>() == static_cast<const CreateFunctionCommand &>(plan).fields_.get<2>() && fields_.get<3>() == static_cast<const CreateFunctionCommand &>(plan).fields_.get<3>() && fields_.get<4>() == static_cast<const CreateFunctionCommand &>(plan).fields_.get<4>() && fields_.get<5>() == static_cast<const CreateFunctionCommand &>(plan).fields_.get<5>(); }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(function_description_detail::identifier_hash(fields_.get<0>()));
        add(std::hash<std::string>{}(function_class_name()));
        add(fields_.get<2>().size()); for (const auto &resource : fields_.get<2>()) { add(size_t(resource.first)); add(std::hash<std::u16string>{}(resource.second)); }
        add(is_temp());
        add(ignore_if_exists());
        add(replace());
        return hash;
    }
private:
    catalyst::PlanningFields<function_description_detail::IdentifierFields, std::string, function_description_detail::ResourceFields, bool, bool, bool> fields_;
};
class DropFunctionCommand final : public LeafRunnableCommand {
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<function_description_detail::IdentifierFields, bool, bool> fields; };
    friend struct catalyst::NodeFactory<DropFunctionCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::FunctionIdentifier identifier, bool if_exists, bool is_temp) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {function_description_detail::store_identifier(std::move(identifier)), if_exists, is_temp}};
    }
public:
    DropFunctionCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::FunctionIdentifier identifier() const { return function_description_detail::identifier(fields_.get<0>()); }
    bool if_exists() const { return fields_.get<1>(); }
    bool is_temp() const { return fields_.get<2>(); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr session) const override {
        if (!is_temp()) throw UnsupportedQueryExecutionPath("DROP FUNCTION requires a persistent function catalog");
        const auto name = identifier();
        if (name.database || name.catalog)
            throw UnsupportedQueryExecutionPath("DROP TEMPORARY FUNCTION requires an unqualified name");
        const auto analyzer = session ? session->analyzer() : PlanningBorrow<const catalyst::Analyzer>{};
        if (!analyzer) throw UnsupportedQueryExecutionPath("DROP TEMPORARY FUNCTION requires the active session catalog");
        const auto result = CollectedPlanResult::empty(output());
        analyzer->catalog_manager()->v1_session_catalog()->drop_temporary_function(name.func_name, if_exists());
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DropFunctionCommand"; }
    std::string arg_string(int32_t) const override { return function_description_detail::identifier_json(fields_.get<0>()); }
    std::string code_arguments() const override { return arg_string(0) + ',' + (if_exists() ? "true" : "false") + ',' + (is_temp() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"identifier", function_description_detail::identifier_json(fields_.get<0>())}, {"ifExists", if_exists() ? "true" : "false"}, {"isTemp", is_temp() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("DropFunctionCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<DropFunctionCommand>::make(access, identifier(), if_exists(), is_temp());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("DropFunctionCommand has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override { return fields_.get<0>() == static_cast<const DropFunctionCommand &>(plan).fields_.get<0>() && fields_.get<1>() == static_cast<const DropFunctionCommand &>(plan).fields_.get<1>() && fields_.get<2>() == static_cast<const DropFunctionCommand &>(plan).fields_.get<2>(); }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(function_description_detail::identifier_hash(fields_.get<0>()));
        add(if_exists());
        add(is_temp());
        return hash;
    }
private:
    catalyst::PlanningFields<function_description_detail::IdentifierFields, bool, bool> fields_;
};
class RefreshFunctionCommand final : public LeafRunnableCommand {
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::optional<std::string>, std::string> fields; };
    friend struct catalyst::NodeFactory<RefreshFunctionCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::optional<std::string> database_name, std::string function_name) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(database_name), std::move(function_name)}};
    }
public:
    RefreshFunctionCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::optional<std::string> & database_name() const { return fields_.get<0>(); }
    const std::string & function_name() const { return fields_.get<1>(); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("RefreshFunctionCommand LP has no enabled function consumer"); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "RefreshFunctionCommand"; }
    std::string arg_string(int32_t) const override { return function_description_detail::option_json(database_name()) + ',' + quote_json(function_name()); }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {{"databaseName", function_description_detail::option_json(database_name())}, {"functionName", quote_json(function_name())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("RefreshFunctionCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<RefreshFunctionCommand>::make(access, database_name(), function_name());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("RefreshFunctionCommand has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override { return fields_.get<0>() == static_cast<const RefreshFunctionCommand &>(plan).fields_.get<0>() && fields_.get<1>() == static_cast<const RefreshFunctionCommand &>(plan).fields_.get<1>(); }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(database_name().has_value()); if (database_name()) add(std::hash<std::string>{}(*database_name()));
        add(std::hash<std::string>{}(function_name()));
        return hash;
    }
private:
    catalyst::PlanningFields<std::optional<std::string>, std::string> fields_;
};
class DescribeFunctionCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children;
        std::tuple<cppgc::Member<const catalyst::ExpressionInfo>, bool, cppgc::Member<const catalyst::Attribute>> fields; };
    friend struct catalyst::NodeFactory<DescribeFunctionCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const catalyst::ExpressionInfo> info, bool is_extended) {
        if (!info) throw std::invalid_argument("DescribeFunctionCommand requires ExpressionInfo");
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        const auto attr = catalyst::NodeFactory<catalyst::AttributeReference>::make(access, "function_desc", duckdb::LogicalType::VARCHAR, false);
        return {std::move(origin), std::move(children), {access.member(info), is_extended, access.member(attr)}};
    }
public:
    DescribeFunctionCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::ExpressionInfo> info() const { return CurrentAccess::get().local(fields_.get<0>()); }
    bool is_extended() const { return fields_.get<1>(); }
    Attributes output() const override { return {CurrentAccess::get().local(fields_.get<2>())}; }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr session) const override {
        const auto runtime = session ? session->command_string_result_runtime() : CommandStringResultRuntime::Ptr{};
        if (!runtime) throw UnsupportedQueryExecutionPath("DESCRIBE FUNCTION requires a command string result runtime");
        const auto metadata = info();
        auto name = metadata->get_name();
        if (const auto &database = metadata->get_db(); database) {
            const auto conf = sql::internal::SQLConf::get();
            const auto format = [&](const std::string &part) {
                return conf->case_sensitive_analysis() ? part : duckdb::StringUtil::Lower(part);
            };
            std::optional<std::string> catalog;
            if (!conf->v1_identifier_no_catalog()) catalog = catalyst::CatalogManager::SESSION_CATALOG_NAME;
            name = catalyst::FunctionIdentifier(format(name), format(*database), std::move(catalog)).unquoted_string();
        }
        std::vector<std::string> rows{"Function: " + name};
        if (const auto &class_name = metadata->get_class_name(); class_name) rows.push_back("Class: " + *class_name);
        rows.push_back("Usage: " + metadata->get_usage());
        if (is_extended()) rows.push_back("Extended Usage:" + metadata->get_extended());
        return runtime->rows(rows);
    }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DescribeFunctionCommand"; }
    std::string arg_string(int32_t) const override { return quote_json(info()->get_name()) + ',' + (is_extended() ? "true" : "false"); }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {{"infoName", quote_json(info()->get_name())}, {"isExtended", is_extended() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("DescribeFunctionCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<DescribeFunctionCommand>::make(access, info(), is_extended());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("DescribeFunctionCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const DescribeFunctionCommand &>(plan);
        return CurrentAccess::get().same_identity(info(), other.info()) && is_extended() == other.is_extended();
    }
    size_t parameter_hash() const override { return CurrentAccess::get().identity_hash(info()) * 31U + size_t(is_extended()); }
private:
    catalyst::PlanningFields<cppgc::Member<const catalyst::ExpressionInfo>, bool, cppgc::Member<const catalyst::Attribute>> fields_;
};
class ShowFunctionsCommand final : public LeafRunnableCommand {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children;
        std::tuple<std::string, std::optional<std::string>, bool, bool, StoredOutput> fields; };
    friend struct catalyst::NodeFactory<ShowFunctionsCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string db, std::optional<std::string> pattern,
            bool show_user_functions, bool show_system_functions, Attributes output) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        StoredOutput stored;
        for (const auto &attribute : output) {
            if (!attribute) throw std::invalid_argument("ShowFunctionsCommand requires output Attributes");
            stored.push_back(access.member(attribute));
        }
        return {std::move(origin), std::move(children), {std::move(db), std::move(pattern), show_user_functions, show_system_functions, std::move(stored)}};
    }
public:
    ShowFunctionsCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &db() const { return fields_.get<0>(); }
    const std::optional<std::string> &pattern() const { return fields_.get<1>(); }
    bool show_user_functions() const { return fields_.get<2>(); }
    bool show_system_functions() const { return fields_.get<3>(); }
    Attributes output() const override {
        auto access = CurrentAccess::get();
        return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<4>());
    }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("ShowFunctionsCommand LP has no enabled function consumer"); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ShowFunctionsCommand"; }
    std::string arg_string(int32_t) const override { return quote_json(db()) + ',' + function_description_detail::option_json(pattern()); }
    std::string code_arguments() const override { return arg_string(0) + ',' + (show_user_functions() ? "true" : "false") + ',' + (show_system_functions() ? "true" : "false") + ',' + output_json(); }
    JsonFields json_fields() const override { return {{"db", quote_json(db())}, {"pattern", function_description_detail::option_json(pattern())},
        {"showUserFunctions", show_user_functions() ? "true" : "false"}, {"showSystemFunctions", show_system_functions() ? "true" : "false"}, {"output", output_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ShowFunctionsCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<ShowFunctionsCommand>::make(access, db(), pattern(), show_user_functions(), show_system_functions(), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (const auto &expression : expressions) {
            const auto attr = access.cast<const catalyst::Attribute>(expression);
            if (!attr) throw std::invalid_argument("ShowFunctionsCommand output requires Attribute");
            attrs.push_back(attr);
        }
        return catalyst::NodeFactory<ShowFunctionsCommand>::make(access, db(), pattern(), show_user_functions(), show_system_functions(), std::move(attrs));
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const ShowFunctionsCommand &>(plan);
        if (db() != other.db() || pattern() != other.pattern() || show_user_functions() != other.show_user_functions() || show_system_functions() != other.show_system_functions()) return false;
        const auto own = output(), theirs = other.output();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<std::string>{}(db());
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(pattern().has_value()); if (pattern()) add(std::hash<std::string>{}(*pattern()));
        add(show_user_functions()); add(show_system_functions());
        for (const auto &attr : output()) add(attr->hash_code());
        return hash;
    }
private:
    std::string output_json() const {
        std::string result = "[";
        for (const auto &attr : output()) { if (result.size() > 1) result += ','; result += attr->to_json(); }
        return result + ']';
    }
    catalyst::PlanningFields<std::string, std::optional<std::string>, bool, bool, StoredOutput> fields_;
};
} // namespace lemo::execution::command
