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
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/catalog/identifier.hpp"
#include "lemo/catalyst/catalog/namespace_change.hpp"
#include "lemo/catalyst/catalog/supports_namespaces.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/plans/logical/ignore_cached_data.hpp"
namespace lemo::execution::command {
class SetCatalogCommand final : public LeafRunnableCommand {
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::string> fields; };
    friend struct catalyst::NodeFactory<SetCatalogCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string catalog_name) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(catalog_name)}};
    }
public:
    SetCatalogCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &catalog_name() const { return fields_.get<0>(); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr session) const override {
        const auto analyzer = session ? session->analyzer() : PlanningBorrow<const catalyst::Analyzer>{};
        if (!analyzer) throw UnsupportedQueryExecutionPath("SET CATALOG requires the active session catalog manager");
        auto result = CollectedPlanResult::empty(output());
        analyzer->catalog_manager()->set_current_catalog(catalog_name());
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "SetCatalogCommand"; }
    std::string arg_string(int32_t) const override { return parameter_json(); }
    std::string code_arguments() const override { return parameter_json(); }
    JsonFields json_fields() const override { return {{"catalogName", parameter_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("SetCatalogCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<SetCatalogCommand>::make(access, catalog_name());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("SetCatalogCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override { return catalog_name() == static_cast<const SetCatalogCommand &>(plan).catalog_name(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(catalog_name()); }
private:
    std::string parameter_json() const {
        return quote_json(catalog_name());
    }
    catalyst::PlanningFields<std::string> fields_;
};
class SetNamespaceCommand final : public LeafRunnableCommand {
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::vector<std::string>> fields; };
    friend struct catalyst::NodeFactory<SetNamespaceCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> name_space) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        return {std::move(origin), std::move(children), {std::move(name_space)}};
    }
public:
    SetNamespaceCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &name_space() const { return fields_.get<0>(); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr session) const override {
        const auto analyzer = session ? session->analyzer() : PlanningBorrow<const catalyst::Analyzer>{};
        if (!analyzer) throw UnsupportedQueryExecutionPath("USE NAMESPACE requires the active session catalog manager");
        auto result = CollectedPlanResult::empty(output());
        analyzer->catalog_manager()->set_current_namespace(name_space());
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "SetNamespaceCommand"; }
    std::string arg_string(int32_t) const override { return parameter_json(); }
    std::string code_arguments() const override { return parameter_json(); }
    JsonFields json_fields() const override { return {{"namespace", parameter_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("SetNamespaceCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<SetNamespaceCommand>::make(access, name_space());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("SetNamespaceCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override { return name_space() == static_cast<const SetNamespaceCommand &>(plan).name_space(); }
    size_t parameter_hash() const override { size_t hash = 0; for (const auto &value : name_space()) hash ^= std::hash<std::string>{}(value) + (hash << 6) + (hash >> 2); return hash; }
private:
    std::string parameter_json() const {
        std::string text = "[";
        for (const auto &value : name_space()) { if (text.size() > 1) text += ','; text += quote_json(value); }
        return text + ']';
    }
    catalyst::PlanningFields<std::vector<std::string>> fields_;
};
class ShowCatalogsCommand final : public LeafRunnableCommand {
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::optional<std::string>, cppgc::Member<const catalyst::Attribute>> fields; };
    friend struct catalyst::NodeFactory<ShowCatalogsCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::optional<std::string> pattern) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        const auto output_0 = catalyst::NodeFactory<catalyst::AttributeReference>::make(access, "catalog", duckdb::LogicalType::VARCHAR, false);
        return {std::move(origin), std::move(children), {std::move(pattern), access.member(output_0)}};
    }
public:
    ShowCatalogsCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::optional<std::string> &pattern() const { return fields_.get<0>(); }
    Attributes output() const override { return {CurrentAccess::get().local(fields_.get<1>())}; }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr session) const override {
        const auto analyzer = session ? session->analyzer() : PlanningBorrow<const catalyst::Analyzer>{};
        if (!analyzer) throw UnsupportedQueryExecutionPath("SHOW CATALOGS requires the active session catalog manager");
        const auto catalogs = analyzer->catalog_manager()->list_catalogs(pattern());
        if (catalogs.empty()) return CollectedPlanResult::empty(output());
        const auto runtime = session->command_string_result_runtime();
        if (!runtime) throw UnsupportedQueryExecutionPath("SHOW CATALOGS requires a command string result runtime");
        return runtime->rows(catalogs);
    }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ShowCatalogsCommand"; }
    std::string arg_string(int32_t) const override { return parameter_json(); }
    std::string code_arguments() const override { return parameter_json(); }
    JsonFields json_fields() const override { return {{"pattern", parameter_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ShowCatalogsCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<ShowCatalogsCommand>::make(access, pattern());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ShowCatalogsCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override { return pattern() == static_cast<const ShowCatalogsCommand &>(plan).pattern(); }
    size_t parameter_hash() const override { return pattern() ? std::hash<std::string>{}(*pattern()) + 1 : 0; }
private:
    std::string parameter_json() const {
        return pattern() ? quote_json(*pattern()) : "null";
    }
    catalyst::PlanningFields<std::optional<std::string>, cppgc::Member<const catalyst::Attribute>> fields_;
};
class ShowCurrentNamespaceCommand final : public LeafRunnableCommand {
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<cppgc::Member<const catalyst::Attribute>, cppgc::Member<const catalyst::Attribute>> fields; };
    friend struct catalyst::NodeFactory<ShowCurrentNamespaceCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        const auto output_0 = catalyst::NodeFactory<catalyst::AttributeReference>::make(access, "catalog", duckdb::LogicalType::VARCHAR, false);
        const auto output_1 = catalyst::NodeFactory<catalyst::AttributeReference>::make(access, "namespace", duckdb::LogicalType::VARCHAR, false);
        return {std::move(origin), std::move(children), {access.member(output_0), access.member(output_1)}};
    }
public:
    ShowCurrentNamespaceCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Attributes output() const override { return {CurrentAccess::get().local(fields_.get<0>()), CurrentAccess::get().local(fields_.get<1>())}; }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr session) const override {
        const auto analyzer = session ? session->analyzer() : PlanningBorrow<const catalyst::Analyzer>{};
        if (!analyzer) throw UnsupportedQueryExecutionPath("SHOW CURRENT NAMESPACE requires the active session catalog manager");
        const auto runtime = session->command_string_result_runtime();
        if (!runtime) throw UnsupportedQueryExecutionPath("SHOW CURRENT NAMESPACE requires a command string result runtime");
        const auto manager = analyzer->catalog_manager();
        const auto catalog = manager->current_catalog();
        if (!catalog) throw std::logic_error("session catalog manager returned no current catalog");
        auto parts = manager->current_namespace();
        std::string qualified_namespace;
        if (!parts.empty()) {
            auto last = std::move(parts.back());
            parts.pop_back();
            qualified_namespace = catalyst::Identifier::of(std::move(parts), std::move(last))->to_string();
        }
        return runtime->row(catalog->name(), qualified_namespace);
    }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ShowCurrentNamespaceCommand"; }
    std::string arg_string(int32_t) const override { return parameter_json(); }
    std::string code_arguments() const override { return parameter_json(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ShowCurrentNamespaceCommand is a leaf");
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<ShowCurrentNamespaceCommand>::make(access);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ShowCurrentNamespaceCommand has no direct expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    std::string parameter_json() const {
        return {};
    }
    catalyst::PlanningFields<cppgc::Member<const catalyst::Attribute>, cppgc::Member<const catalyst::Attribute>> fields_;
};
class UnsetNamespacePropertiesCommand final : public UnaryRunnableCommand {
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::vector<std::string>> fields; };
    friend struct catalyst::NodeFactory<UnsetNamespacePropertiesCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr ident, std::vector<std::string> prop_keys) {
        auto origin = capture_origin();
        auto children = catalyst::UnaryLike<RunnableCommand>::prepare_children(access, {std::move(ident)});
        return {std::move(origin), std::move(children), {std::move(prop_keys)}};
    }
public:
    UnsetNamespacePropertiesCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &prop_keys() const { return fields_.get<0>(); }
    Ptr ident() const { return child(); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override {
        auto access = CurrentAccess::get();
        const auto target = access.cast<const catalyst::ResolvedNamespace>(ident());
        if (!target) throw UnsupportedQueryExecutionPath("UNSET NAMESPACE PROPERTIES requires a resolved namespace");
        const auto catalog = access.cast<const catalyst::SupportsNamespaces>(target->catalog());
        if (!catalog)
            throw UnsupportedQueryExecutionPath("UNSET NAMESPACE PROPERTIES requires a catalog that supports namespaces");
        std::vector<std::shared_ptr<const catalyst::NamespaceChange>> changes;
        changes.reserve(prop_keys().size());
        for (const auto &key : prop_keys())
            changes.push_back(std::make_shared<const catalyst::NamespaceChange::RemoveProperty>(key));
        const auto result = CollectedPlanResult::empty(output());
        catalog->alter_namespace(target->name_space(), changes);
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnsetNamespacePropertiesCommand"; }
    std::string arg_string(int32_t) const override { return parameter_json(); }
    std::string code_arguments() const override { return ident()->as_code() + ',' + parameter_json(); }
    JsonFields json_fields() const override { return {{"ident", ident()->to_json()}, {"propKeys", parameter_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<UnsetNamespacePropertiesCommand>::make(access, children.at(0), prop_keys());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("UnsetNamespacePropertiesCommand has no direct expressions");
        return copy_with_children({child()});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override { return prop_keys() == static_cast<const UnsetNamespacePropertiesCommand &>(plan).prop_keys(); }
    size_t parameter_hash() const override { size_t hash = 0; for (const auto &value : prop_keys()) hash ^= std::hash<std::string>{}(value) + (hash << 6) + (hash >> 2); return hash; }
private:
    std::string parameter_json() const {
        std::string text = "[";
        for (const auto &value : prop_keys()) { if (text.size() > 1) text += ','; text += quote_json(value); }
        return text + ']';
    }
    catalyst::PlanningFields<std::vector<std::string>> fields_;
};
class ClearCacheCommand final : public LeafRunnableCommand, public catalyst::IgnoreCachedData {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    friend struct catalyst::NodeFactory<ClearCacheCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access) {
        return {capture_origin(), catalyst::LeafLike<RunnableCommand>::prepare_children(access, {})};
    }
public:
    ClearCacheCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)) {}
    static PlanningBorrow<const ClearCacheCommand> instance() {
        auto access = CurrentAccess::get();
        return access.host_service<ClearCacheCommand>("logical.clear_cache_command", [](PlanningOwnerAccess &owner) {
            return catalyst::NodeFactory<ClearCacheCommand>::make(owner);
        });
    }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("ClearCacheCommand LP has no enabled command consumer"); }
    std::string node_name() const override { return "ClearCacheCommand"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ClearCacheCommand is a leaf");
        return instance();
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ClearCacheCommand has no expressions");
        return instance();
    }
    bool same_parameters(const catalyst::LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
} // namespace lemo::execution::command
