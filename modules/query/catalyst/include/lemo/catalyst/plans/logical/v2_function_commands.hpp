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
#include "lemo/catalyst/catalog/function_resources.hpp"
#include "lemo/catalyst/catalog/user_defined_function.hpp"

namespace lemo::catalyst {
// v2Commands.scala: immutable logical descriptions; no catalog or file operations.
class DescribeFunction final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<bool> fields; };
    friend struct NodeFactory<DescribeFunction>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool is_extended) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {std::move(is_extended)}};
    }
public:
    DescribeFunction(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool is_extended() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DescribeFunction"; }
    std::string arg_string(int32_t) const override { return is_extended_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"isExtended", is_extended_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<DescribeFunction>::make(access, children.at(0), is_extended());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("DescribeFunction has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const DescribeFunction &>(plan);
        return is_extended() == other.is_extended();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(is_extended());
        return hash;
    }
private:
    std::string is_extended_json() const { return std::string(is_extended() ? "true" : "false"); }
    PlanningFields<bool> fields_;
};
class CreateUserDefinedFunction final : public UnaryCommand {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<std::optional<std::string>, std::string, std::optional<std::string>, std::optional<std::string>, std::optional<std::string>, std::optional<bool>, std::optional<bool>, RoutineLanguage, bool, bool, bool> fields; };
    friend struct NodeFactory<CreateUserDefinedFunction>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::optional<std::string> input_param_text, std::string return_type_text, std::optional<std::string> expr_text, std::optional<std::string> query_text, std::optional<std::string> comment, std::optional<bool> is_deterministic, std::optional<bool> contains_sql, RoutineLanguage language, bool is_table_func, bool ignore_if_exists, bool replace) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        if (language != RoutineLanguage::SQL) throw std::invalid_argument("unsupported routine language");
        return {std::move(origin), std::move(children), {std::move(input_param_text), std::move(return_type_text), std::move(expr_text), std::move(query_text), std::move(comment), std::move(is_deterministic), std::move(contains_sql), std::move(language), std::move(is_table_func), std::move(ignore_if_exists), std::move(replace)}};
    }
public:
    CreateUserDefinedFunction(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::optional<std::string> & input_param_text() const { return fields_.get<0>(); }
    const std::string & return_type_text() const { return fields_.get<1>(); }
    const std::optional<std::string> & expr_text() const { return fields_.get<2>(); }
    const std::optional<std::string> & query_text() const { return fields_.get<3>(); }
    const std::optional<std::string> & comment() const { return fields_.get<4>(); }
    const std::optional<bool> & is_deterministic() const { return fields_.get<5>(); }
    const std::optional<bool> & contains_sql() const { return fields_.get<6>(); }
    const RoutineLanguage & language() const { return fields_.get<7>(); }
    bool is_table_func() const { return fields_.get<8>(); }
    bool ignore_if_exists() const { return fields_.get<9>(); }
    bool replace() const { return fields_.get<10>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "CreateUserDefinedFunction"; }
    std::string arg_string(int32_t) const override { return input_param_text_json() + ',' + return_type_text_json() + ',' + expr_text_json() + ',' + query_text_json() + ',' + comment_json() + ',' + is_deterministic_json() + ',' + contains_sql_json() + ',' + language_json() + ',' + is_table_func_json() + ',' + ignore_if_exists_json() + ',' + replace_json(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + arg_string(0); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"inputParamText", input_param_text_json()}, {"returnTypeText", return_type_text_json()}, {"exprText", expr_text_json()}, {"queryText", query_text_json()}, {"comment", comment_json()}, {"isDeterministic", is_deterministic_json()}, {"containsSQL", contains_sql_json()}, {"language", language_json()}, {"isTableFunc", is_table_func_json()}, {"ignoreIfExists", ignore_if_exists_json()}, {"replace", replace_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<CreateUserDefinedFunction>::make(access, children.at(0), input_param_text(), return_type_text(), expr_text(), query_text(), comment(), is_deterministic(), contains_sql(), language(), is_table_func(), ignore_if_exists(), replace());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CreateUserDefinedFunction has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const CreateUserDefinedFunction &>(plan);
        return input_param_text() == other.input_param_text() && return_type_text() == other.return_type_text() && expr_text() == other.expr_text() && query_text() == other.query_text() && comment() == other.comment() && is_deterministic() == other.is_deterministic() && contains_sql() == other.contains_sql() && language() == other.language() && is_table_func() == other.is_table_func() && ignore_if_exists() == other.ignore_if_exists() && replace() == other.replace();
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(input_param_text().has_value()); if (input_param_text()) { add(std::hash<std::string>{}((*input_param_text()))); }
        add(std::hash<std::string>{}(return_type_text()));
        add(expr_text().has_value()); if (expr_text()) { add(std::hash<std::string>{}((*expr_text()))); }
        add(query_text().has_value()); if (query_text()) { add(std::hash<std::string>{}((*query_text()))); }
        add(comment().has_value()); if (comment()) { add(std::hash<std::string>{}((*comment()))); }
        add(is_deterministic().has_value()); if (is_deterministic()) { add((*is_deterministic())); }
        add(contains_sql().has_value()); if (contains_sql()) { add((*contains_sql())); }
        add(static_cast<size_t>(language()));
        add(is_table_func());
        add(ignore_if_exists());
        add(replace());
        return hash;
    }
private:
    std::string input_param_text_json() const { return (input_param_text().has_value() ? quote_json((*input_param_text())) : std::string("null")); }
    std::string return_type_text_json() const { return quote_json(return_type_text()); }
    std::string expr_text_json() const { return (expr_text().has_value() ? quote_json((*expr_text())) : std::string("null")); }
    std::string query_text_json() const { return (query_text().has_value() ? quote_json((*query_text())) : std::string("null")); }
    std::string comment_json() const { return (comment().has_value() ? quote_json((*comment())) : std::string("null")); }
    std::string is_deterministic_json() const { return (is_deterministic().has_value() ? std::string((*is_deterministic()) ? "true" : "false") : std::string("null")); }
    std::string contains_sql_json() const { return (contains_sql().has_value() ? std::string((*contains_sql()) ? "true" : "false") : std::string("null")); }
    std::string language_json() const { return quote_json("SQL"); }
    std::string is_table_func_json() const { return std::string(is_table_func() ? "true" : "false"); }
    std::string ignore_if_exists_json() const { return std::string(ignore_if_exists() ? "true" : "false"); }
    std::string replace_json() const { return std::string(replace() ? "true" : "false"); }
    PlanningFields<std::optional<std::string>, std::string, std::optional<std::string>, std::optional<std::string>, std::optional<std::string>, std::optional<bool>, std::optional<bool>, RoutineLanguage, bool, bool, bool> fields_;
};

class CreateFunction final : public UnaryCommand {
private:
    using StoredResources = std::vector<std::pair<FunctionResourceType, std::u16string>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<Command>::PreparedChildren children;
        std::tuple<std::string, StoredResources, bool, bool> fields;
    };
    friend struct NodeFactory<CreateFunction>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::string class_name,
            std::vector<FunctionResource> resources, bool if_exists, bool replace) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        StoredResources stored;
        stored.reserve(resources.size());
        for (auto &resource : resources) stored.emplace_back(resource.resource_type, std::move(resource.uri));
        return {std::move(origin), std::move(children), {std::move(class_name), std::move(stored), if_exists, replace}};
    }
public:
    CreateFunction(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &function_class_name() const { return fields_.get<0>(); }
    std::vector<FunctionResource> resources() const {
        std::vector<FunctionResource> result;
        result.reserve(fields_.get<1>().size());
        for (const auto &resource : fields_.get<1>()) result.push_back({resource.first, resource.second});
        return result;
    }
    bool if_exists() const { return fields_.get<2>(); }
    bool replace() const { return fields_.get<3>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "CreateFunction"; }
    std::string arg_string(int32_t) const override { return quote_json(function_class_name()) + ',' + resources_json() + ',' + (if_exists() ? "true" : "false") + ',' + (replace() ? "true" : "false"); }
    std::string code_arguments() const override {
        return child()->as_code() + ',' + arg_string(0);
    }
    JsonFields json_fields() const override {
        return {{"child", child()->to_json()}, {"className", quote_json(function_class_name())}, {"resources", resources_json()},
            {"ifExists", if_exists() ? "true" : "false"}, {"replace", replace() ? "true" : "false"}};
    }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<CreateFunction>::make(access, children.at(0), function_class_name(), resources(), if_exists(), replace());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CreateFunction has no expression fields");
        return copy_with_children({child()});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const CreateFunction &>(plan);
        return function_class_name() == other.function_class_name() && fields_.get<1>() == other.fields_.get<1>() &&
            if_exists() == other.if_exists() && replace() == other.replace();
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<std::string>{}(function_class_name());
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(fields_.get<1>().size());
        for (const auto &resource : fields_.get<1>()) {
            add(static_cast<size_t>(resource.first));
            add(std::hash<std::u16string>{}(resource.second));
        }
        add(if_exists()); add(replace());
        return hash;
    }
private:
    // Diagnostic JSON preserves Java string code units, including unpaired
    // surrogates. Resource loading/conversion is a later consumer's concern.
    static std::string uri_json(const std::u16string &uri) {
        constexpr char hex[] = "0123456789abcdef";
        std::string result = "\"";
        for (uint16_t unit : uri) {
            result += "\\u";
            for (int shift = 12; shift >= 0; shift -= 4) result += hex[(unit >> shift) & 15];
        }
        return result + '\"';
    }
    std::string resources_json() const {
        std::string result = "[";
        for (const auto &resource : fields_.get<1>()) {
            if (result.size() > 1) result += ',';
            result += "{\"resourceType\":" + quote_json(function_resource_type_name(resource.first)) +
                ",\"uri\":" + uri_json(resource.second) + '}';
        }
        return result + ']';
    }
    PlanningFields<std::string, StoredResources, bool, bool> fields_;
};
} // namespace lemo::catalyst
