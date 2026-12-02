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
#include "lemo/catalyst/plans/logical/v2_view_commands.hpp"
namespace lemo::execution::command {
// Spark 4.0.1 views.scala:352-385; declaration only, before session access.
class AlterViewSchemaBindingCommand final : public LeafRunnableCommand {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<table_description_detail::IdentifierFields, catalyst::ViewSchemaMode> fields; };
    friend struct catalyst::NodeFactory<AlterViewSchemaBindingCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier name, catalyst::ViewSchemaMode mode) {
        return {capture_origin(), catalyst::LeafLike<RunnableCommand>::prepare_children(access, {}), {table_description_detail::store_identifier(std::move(name)), mode}};
    }
public:
    AlterViewSchemaBindingCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier name() const { return table_description_detail::identifier(fields_.get<0>()); }
    catalyst::ViewSchemaMode view_schema_mode() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("AlterViewSchemaBindingCommand LP has no enabled view catalog consumer"); }
    std::string node_name() const override { return "AlterViewSchemaBindingCommand"; }
    std::string arg_string(int32_t) const override { return name().to_string() + ',' + catalyst::view_command_detail::schema_mode_json(view_schema_mode()); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + catalyst::view_command_detail::schema_mode_json(view_schema_mode()); }
    JsonFields json_fields() const override { return {{"name", table_description_detail::json(fields_.get<0>())}, {"viewSchemaMode", catalyst::view_command_detail::schema_mode_json(view_schema_mode())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("AlterViewSchemaBindingCommand is a leaf");
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<AlterViewSchemaBindingCommand>::make(access, name(), view_schema_mode());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("AlterViewSchemaBindingCommand has no expression fields");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override { const auto &other = static_cast<const AlterViewSchemaBindingCommand &>(plan); return name() == other.name() && view_schema_mode() == other.view_schema_mode(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(table_description_detail::json(fields_.get<0>())) * 31 + static_cast<size_t>(view_schema_mode()); }
private:
    catalyst::PlanningFields<table_description_detail::IdentifierFields, catalyst::ViewSchemaMode> fields_;
};
} // namespace lemo::execution::command
