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
#include "lemo/execution/command/legacy_function_descriptions.hpp"
#include "lemo/catalyst/plans/logical/ignore_cached_data.hpp"
#include "lemo/catalyst/catalog/user_defined_function.hpp"
namespace lemo::execution::command {
// LP composition. Registration, configuration capture and parameter validators
// belong to the disabled function-registration consumer.
class CreateUserDefinedFunctionCommand : public LeafRunnableCommand, public catalyst::IgnoreCachedData {
public:
    static Ptr create(catalyst::FunctionIdentifier name, std::optional<std::string> input_param_text, std::string return_type_text, std::optional<std::string> expr_text, std::optional<std::string> query_text, std::optional<std::string> comment, std::optional<bool> is_deterministic, std::optional<bool> contains_sql, catalyst::RoutineLanguage language, bool is_table_func, bool is_temp, bool ignore_if_exists, bool replace);
protected:
    using LeafRunnableCommand::LeafRunnableCommand;
};
namespace sql_function_command_detail {
inline std::string json(const function_description_detail::IdentifierFields &id) { return function_description_detail::identifier_json(id); }
inline std::string json(const std::string &text) { return catalyst::AnyTreeNode::quote_json(text); }
inline std::string json(const std::optional<std::string> &text) { return text ? json(*text) : "null"; }
inline std::string json(bool value) { return value ? "true" : "false"; }
inline std::string json(const std::optional<bool> &value) { return value ? json(*value) : "null"; }
}
class CreateSQLFunctionCommand final : public CreateUserDefinedFunctionCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<function_description_detail::IdentifierFields, std::optional<std::string>, std::string, std::optional<std::string>, std::optional<std::string>, std::optional<std::string>, std::optional<bool>, std::optional<bool>, bool, bool, bool, bool> fields; };
    friend struct catalyst::NodeFactory<CreateSQLFunctionCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::FunctionIdentifier name, std::optional<std::string> input_param_text, std::string return_type_text, std::optional<std::string> expr_text, std::optional<std::string> query_text, std::optional<std::string> comment, std::optional<bool> is_deterministic, std::optional<bool> contains_sql, bool is_table_func, bool is_temp, bool ignore_if_exists, bool replace) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {function_description_detail::store_identifier(std::move(name)), std::move(input_param_text), std::move(return_type_text), std::move(expr_text), std::move(query_text), std::move(comment), std::move(is_deterministic), std::move(contains_sql), std::move(is_table_func), std::move(is_temp), std::move(ignore_if_exists), std::move(replace)}};
    }
public:
    CreateSQLFunctionCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : CreateUserDefinedFunctionCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::FunctionIdentifier name() const { return function_description_detail::identifier(fields_.get<0>()); }
    const std::optional<std::string> &input_param_text() const { return fields_.get<1>(); }
    const std::string &return_type_text() const { return fields_.get<2>(); }
    const std::optional<std::string> &expr_text() const { return fields_.get<3>(); }
    const std::optional<std::string> &query_text() const { return fields_.get<4>(); }
    const std::optional<std::string> &comment() const { return fields_.get<5>(); }
    const std::optional<bool> &is_deterministic() const { return fields_.get<6>(); }
    const std::optional<bool> &contains_sql() const { return fields_.get<7>(); }
    const bool &is_table_func() const { return fields_.get<8>(); }
    const bool &is_temp() const { return fields_.get<9>(); }
    const bool &ignore_if_exists() const { return fields_.get<10>(); }
    const bool &replace() const { return fields_.get<11>(); }
    void Trace(cppgc::Visitor *visitor) const override { CreateUserDefinedFunctionCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("CreateSQLFunctionCommand LP has no enabled SQL function registration consumer"); }
    std::string node_name() const override { return "CreateSQLFunctionCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return sql_function_command_detail::json(fields_.get<0>()) + ',' + sql_function_command_detail::json(fields_.get<1>()) + ',' + sql_function_command_detail::json(fields_.get<2>()) + ',' + sql_function_command_detail::json(fields_.get<3>()) + ',' + sql_function_command_detail::json(fields_.get<4>()) + ',' + sql_function_command_detail::json(fields_.get<5>()) + ',' + sql_function_command_detail::json(fields_.get<6>()) + ',' + sql_function_command_detail::json(fields_.get<7>()) + ',' + sql_function_command_detail::json(fields_.get<8>()) + ',' + sql_function_command_detail::json(fields_.get<9>()) + ',' + sql_function_command_detail::json(fields_.get<10>()) + ',' + sql_function_command_detail::json(fields_.get<11>()); }
    JsonFields json_fields() const override { return {{"name", sql_function_command_detail::json(fields_.get<0>())}, {"inputParamText", sql_function_command_detail::json(fields_.get<1>())}, {"returnTypeText", sql_function_command_detail::json(fields_.get<2>())}, {"exprText", sql_function_command_detail::json(fields_.get<3>())}, {"queryText", sql_function_command_detail::json(fields_.get<4>())}, {"comment", sql_function_command_detail::json(fields_.get<5>())}, {"isDeterministic", sql_function_command_detail::json(fields_.get<6>())}, {"containsSQL", sql_function_command_detail::json(fields_.get<7>())}, {"isTableFunc", sql_function_command_detail::json(fields_.get<8>())}, {"isTemp", sql_function_command_detail::json(fields_.get<9>())}, {"ignoreIfExists", sql_function_command_detail::json(fields_.get<10>())}, {"replace", sql_function_command_detail::json(fields_.get<11>())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CreateSQLFunctionCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<CreateSQLFunctionCommand>::make(access, name(), input_param_text(), return_type_text(), expr_text(), query_text(), comment(), is_deterministic(), contains_sql(), is_table_func(), is_temp(), ignore_if_exists(), replace());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CreateSQLFunctionCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const CreateSQLFunctionCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>() && fields_.get<3>() == other.fields_.get<3>() && fields_.get<4>() == other.fields_.get<4>() && fields_.get<5>() == other.fields_.get<5>() && fields_.get<6>() == other.fields_.get<6>() && fields_.get<7>() == other.fields_.get<7>() && fields_.get<8>() == other.fields_.get<8>() && fields_.get<9>() == other.fields_.get<9>() && fields_.get<10>() == other.fields_.get<10>() && fields_.get<11>() == other.fields_.get<11>();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    catalyst::PlanningFields<function_description_detail::IdentifierFields, std::optional<std::string>, std::string, std::optional<std::string>, std::optional<std::string>, std::optional<std::string>, std::optional<bool>, std::optional<bool>, bool, bool, bool, bool> fields_;
};
inline catalyst::LogicalPlan::Ptr CreateUserDefinedFunctionCommand::create(catalyst::FunctionIdentifier name, std::optional<std::string> input_param_text, std::string return_type_text, std::optional<std::string> expr_text, std::optional<std::string> query_text, std::optional<std::string> comment, std::optional<bool> is_deterministic, std::optional<bool> contains_sql, catalyst::RoutineLanguage language, bool is_table_func, bool is_temp, bool ignore_if_exists, bool replace) {
    if (language != catalyst::RoutineLanguage::SQL) throw std::invalid_argument("unsupported routine language");
    auto access = CurrentAccess::get();
    return catalyst::NodeFactory<CreateSQLFunctionCommand>::make(access, std::move(name), std::move(input_param_text), std::move(return_type_text), std::move(expr_text), std::move(query_text), std::move(comment), std::move(is_deterministic), std::move(contains_sql), is_table_func, is_temp, ignore_if_exists, replace);
}
} // namespace lemo::execution::command
