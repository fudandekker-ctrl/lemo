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
#include "lemo/catalyst/catalog/catalog_table.hpp"
#include "lemo/catalyst/plans/logical/planning_native_relations.hpp"
namespace lemo::execution::command {
class DropTempViewCommand final : public LeafRunnableCommand {
    using NativeIdentifier = catalyst::QualifiedNative<std::shared_ptr<const catalyst::Identifier>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<NativeIdentifier> fields; };
    friend struct catalyst::NodeFactory<DropTempViewCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::shared_ptr<const catalyst::Identifier> ident) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        if (!ident) throw std::invalid_argument("DropTempViewCommand requires an Identifier");
        return {std::move(origin), std::move(children), {catalyst::qualify_native(std::move(ident))}};
    }
public:
    DropTempViewCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::shared_ptr<const catalyst::Identifier> &ident() const { return fields_.get<0>().get(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("DropTempViewCommand LP has no enabled table metadata consumer"); }
    std::string node_name() const override { return "DropTempViewCommand"; }
    std::string arg_string(int32_t) const override { return ident()->to_string(); }
    std::string code_arguments() const override { return identifier_json(); }
    JsonFields json_fields() const override { return {{"ident", identifier_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("DropTempViewCommand is a leaf");
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<DropTempViewCommand>::make(access, ident());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("DropTempViewCommand has no Product expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override { return ident()->equals(*static_cast<const DropTempViewCommand &>(plan).ident()); }
    size_t parameter_hash() const override { return ident()->hash_code(); }
private:
    std::string identifier_json() const { return "{\"namespace\":" + table_description_detail::json(ident()->name_space()) + ",\"name\":" + quote_json(ident()->name()) + '}'; }
    catalyst::PlanningFields<NativeIdentifier> fields_;
};
class CreateTableLikeCommand final : public LeafRunnableCommand {
public:
    using Properties = std::map<std::string, std::string>;
private:
    using IdentifierFields = table_description_detail::IdentifierFields;
    using StorageFields = std::tuple<std::optional<std::string>, std::optional<std::string>, std::optional<std::string>, std::optional<std::string>, bool, Properties>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<IdentifierFields, IdentifierFields, StorageFields, std::optional<std::string>, Properties, bool> fields; };
    friend struct catalyst::NodeFactory<CreateTableLikeCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier target_table, catalyst::TableIdentifier source_table,
            catalyst::CatalogStorageFormat file_format, std::optional<std::string> provider, Properties properties, bool if_not_exists) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        StorageFields format{std::move(file_format.location_uri), std::move(file_format.input_format), std::move(file_format.output_format),
            std::move(file_format.serde), file_format.compressed, std::move(file_format.properties)};
        return {std::move(origin), std::move(children), {table_description_detail::store_identifier(std::move(target_table)),
            table_description_detail::store_identifier(std::move(source_table)), std::move(format), std::move(provider), std::move(properties), if_not_exists}};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier target_table, catalyst::TableIdentifier source_table,
            catalyst::CatalogStorageFormat file_format, std::optional<std::string> provider, bool if_not_exists) {
        return prepare(access, std::move(target_table), std::move(source_table), std::move(file_format), std::move(provider), Properties{}, if_not_exists);
    }
public:
    CreateTableLikeCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier target_table() const { return table_description_detail::identifier(fields_.get<0>()); }
    catalyst::TableIdentifier source_table() const { return table_description_detail::identifier(fields_.get<1>()); }
    catalyst::CatalogStorageFormat file_format() const {
        const auto &stored = fields_.get<2>();
        return {std::get<0>(stored), std::get<1>(stored), std::get<2>(stored), std::get<3>(stored), std::get<4>(stored), std::get<5>(stored)};
    }
    const std::optional<std::string> &provider() const { return fields_.get<3>(); }
    const Properties &properties() const { return fields_.get<4>(); }
    bool if_not_exists() const { return fields_.get<5>(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("CreateTableLikeCommand LP has no enabled table metadata consumer"); }
    std::string node_name() const override { return "CreateTableLikeCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override {
        return table_description_detail::json(fields_.get<0>()) + ',' + table_description_detail::json(fields_.get<1>()) + ',' + storage_json() + ',' +
            table_description_detail::json(provider()) + ',' + table_description_detail::json(properties()) + ',' + (if_not_exists() ? "true" : "false");
    }
    JsonFields json_fields() const override { return {{"targetTable", table_description_detail::json(fields_.get<0>())}, {"sourceTable", table_description_detail::json(fields_.get<1>())},
        {"fileFormat", storage_json()}, {"provider", table_description_detail::json(provider())}, {"properties", table_description_detail::json(properties())}, {"ifNotExists", if_not_exists() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CreateTableLikeCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<CreateTableLikeCommand>::make(access, target_table(), source_table(), file_format(), provider(), properties(), if_not_exists());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CreateTableLikeCommand has no Product expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const CreateTableLikeCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && fields_.get<1>() == other.fields_.get<1>() && fields_.get<2>() == other.fields_.get<2>() &&
            provider() == other.provider() && properties() == other.properties() && if_not_exists() == other.if_not_exists();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(code_arguments()); }
private:
    std::string storage_json() const {
        const auto value = file_format();
        return "{\"locationUri\":" + table_description_detail::json(value.location_uri) + ",\"inputFormat\":" + table_description_detail::json(value.input_format) +
            ",\"outputFormat\":" + table_description_detail::json(value.output_format) + ",\"serde\":" + table_description_detail::json(value.serde) +
            ",\"compressed\":" + (value.compressed ? "true" : "false") + ",\"properties\":" + table_description_detail::json(value.properties) + '}';
    }
    catalyst::PlanningFields<IdentifierFields, IdentifierFields, StorageFields, std::optional<std::string>, Properties, bool> fields_;
};
} // namespace lemo::execution::command
