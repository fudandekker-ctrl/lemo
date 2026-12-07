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
#include "lemo/execution/command/analysis_only_runnable_command.hpp"
#include "lemo/execution/command/table_descriptions.hpp"
#include "lemo/catalyst/plans/logical/v2_view_commands.hpp"
#include "lemo/catalyst/analysis/view_type.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/plans/logical/view.hpp"
namespace lemo::execution::command {
class CreateViewCommand;
class AlterViewAsCommand;

class ViewCommandHost : public PlanningHeapObject {
public:
    virtual void create_view(const CreateViewCommand &) const = 0;
    virtual void alter_view_as(const AlterViewAsCommand &) const = 0;
protected:
    using PlanningHeapObject::PlanningHeapObject;
    // The catalog supplies the identity of the existing persistent definition.
    static void check_cyclic_view_reference(const catalyst::LogicalPlan::Ptr &, const catalyst::TableIdentifier &);
};

namespace view_description_detail {
inline void require_acyclic_definition(const catalyst::LogicalPlan::Ptr &plan,
        const catalyst::TableIdentifier &target, const std::vector<catalyst::TableIdentifier> &path) {
    namespace c = catalyst;
    auto access = c::CurrentAccess::get();
    if (const auto view = access.cast<const c::View>(plan)) {
        const auto &name = view->desc().identifier;
        auto nested_path = path;
        nested_path.push_back(name);
        if (name == target) {
            std::string cycle;
            for (const auto &element : nested_path) {
                if (!cycle.empty()) cycle += " -> ";
                cycle += element.quoted_string();
            }
            throw c::AnalysisException("RECURSIVE_VIEW", "42K0H",
                {{"viewIdent", target.quoted_string()}, {"newPath", cycle}},
                view->origin(), "Recursive view definition: " + cycle);
        }
        require_acyclic_definition(view->child(), target, nested_path);
    } else {
        for (const auto &child : plan->children())
            require_acyclic_definition(child, target, path);
    }
    for (const auto &expression : plan->expressions()) {
        if (const auto subquery = access.cast<const c::SubqueryExpression<c::LogicalPlan>>(expression))
            require_acyclic_definition(subquery->plan(), target, path);
    }
}

inline std::string columns_json(const std::vector<std::pair<std::string, std::optional<std::string>>> &columns) {
    std::string text = "[";
    for (const auto &column : columns) { if (text.size() > 1) text += ','; text += '[' + table_description_detail::json(column.first) + ',' + table_description_detail::json(column.second) + ']'; }
    return text + ']';
}
inline std::string view_type_json(catalyst::ViewType type) {
    switch (type) {
    case catalyst::ViewType::LocalTempView: return catalyst::AnyTreeNode::quote_json("LocalTempView");
    case catalyst::ViewType::GlobalTempView: return catalyst::AnyTreeNode::quote_json("GlobalTempView");
    case catalyst::ViewType::PersistedView: return catalyst::AnyTreeNode::quote_json("PersistedView");
    }
    throw std::invalid_argument("unknown native ViewType");
}
}
inline void ViewCommandHost::check_cyclic_view_reference(const catalyst::LogicalPlan::Ptr &plan,
        const catalyst::TableIdentifier &existing) {
    view_description_detail::require_acyclic_definition(plan, existing, {existing});
}

// Spark 4.0.1 command/views.scala:65-240.
class CreateViewCommand final : public AnalysisOnlyRunnableCommand, public catalyst::CreateTempView {
public:
    using UserColumns = std::vector<std::pair<std::string, std::optional<std::string>>>;
private:
    using StoredPlan = std::vector<cppgc::Member<const catalyst::LogicalPlan>>;
    using Fields = catalyst::PlanningFields<table_description_detail::IdentifierFields, UserColumns, std::optional<std::string>, std::optional<std::string>,
        std::map<std::string, std::string>, std::optional<std::string>, StoredPlan, bool, bool, catalyst::ViewType, catalyst::ViewSchemaMode, bool, std::vector<std::string>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct catalyst::NodeFactory<CreateViewCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier name, UserColumns columns, std::optional<std::string> comment,
            std::optional<std::string> collation, std::map<std::string, std::string> properties, std::optional<std::string> original_text, Ptr plan,
            bool allow_existing, bool replace, catalyst::ViewType type, catalyst::ViewSchemaMode mode = catalyst::ViewSchemaMode::Unsupported,
            bool analyzed = false, std::vector<std::string> referred_functions = {}) {
        if (!plan) throw std::invalid_argument("CreateViewCommand requires a plan");
        return {capture_origin(), Fields(std::make_tuple(table_description_detail::store_identifier(std::move(name)), std::move(columns), std::move(comment), std::move(collation),
            std::move(properties), std::move(original_text), StoredPlan{access.member(plan)}, allow_existing, replace, type, mode, analyzed, std::move(referred_functions)))};
    }
public:
    CreateViewCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AnalysisOnlyRunnableCommand(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier name() const { return table_description_detail::identifier(fields_.get<0>()); }
    const UserColumns &user_specified_columns() const { return fields_.get<1>(); }
    const std::optional<std::string> &comment() const { return fields_.get<2>(); }
    const std::optional<std::string> &collation() const override { return fields_.get<3>(); }
    const std::map<std::string, std::string> &properties() const { return fields_.get<4>(); }
    const std::optional<std::string> &original_text() const { return fields_.get<5>(); }
    Ptr plan() const { return children_to_analyze()[0]; }
    bool allow_existing() const { return fields_.get<7>(); }
    bool replace() const { return fields_.get<8>(); }
    catalyst::ViewType view_type() const { return fields_.get<9>(); }
    catalyst::ViewSchemaMode view_schema_mode() const { return fields_.get<10>(); }
    bool is_analyzed() const override { return fields_.get<11>(); }
    const std::vector<std::string> &referred_temp_functions() const { return fields_.get<12>(); }
    catalyst::PlanningChildrenView<const catalyst::LogicalPlan> children_to_analyze() const override { return this->member_view(fields_.get<6>()); }
    void Trace(cppgc::Visitor *visitor) const override { AnalysisOnlyRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr session) const override {
        const auto host = session ? session->view_command_host() : PlanningBorrow<const ViewCommandHost>{};
        if (!host) throw std::logic_error("view command LP has no enabled view catalog consumer");
        if (!is_analyzed()) throw UnsupportedQueryExecutionPath("view command requires completed analysis");
        const auto result = CollectedPlanResult::empty(output());
        host->create_view(*this);
        return result;
    }
    std::string node_name() const override { return "CreateViewCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override {
        return table_description_detail::json(fields_.get<0>()) + ',' + view_description_detail::columns_json(user_specified_columns()) + ',' + table_description_detail::json(comment()) + ',' +
            table_description_detail::json(collation()) + ',' + table_description_detail::json(properties()) + ',' + table_description_detail::json(original_text()) + ',' + plan()->as_code() + ',' +
            (allow_existing() ? "true" : "false") + ',' + (replace() ? "true" : "false") + ',' + view_description_detail::view_type_json(view_type()) + ',' +
            catalyst::view_command_detail::schema_mode_json(view_schema_mode()) + ',' + (is_analyzed() ? "true" : "false") + ',' + table_description_detail::json(referred_temp_functions());
    }
    JsonFields json_fields() const override {
        return {{"name", table_description_detail::json(fields_.get<0>())}, {"userSpecifiedColumns", view_description_detail::columns_json(user_specified_columns())}, {"comment", table_description_detail::json(comment())},
            {"collation", table_description_detail::json(collation())}, {"properties", table_description_detail::json(properties())}, {"originalText", table_description_detail::json(original_text())}, {"plan", plan()->to_json()},
            {"allowExisting", allow_existing() ? "true" : "false"}, {"replace", replace() ? "true" : "false"}, {"viewType", view_description_detail::view_type_json(view_type())},
            {"viewSchemaMode", catalyst::view_command_detail::schema_mode_json(view_schema_mode())}, {"isAnalyzed", is_analyzed() ? "true" : "false"}, {"referredTempFunctions", table_description_detail::json(referred_temp_functions())}};
    }
protected:
    Ptr saved_plan() const override { return plan(); }
    Ptr with_saved_plan(Ptr replacement) const override {
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<CreateViewCommand>::make(access, name(), user_specified_columns(), comment(), collation(), properties(), original_text(), replacement,
            allow_existing(), replace(), view_type(), view_schema_mode(), is_analyzed(), referred_temp_functions());
    }
    Ptr with_analyzed_state(bool analyzed, std::vector<std::string> functions) const override {
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<CreateViewCommand>::make(access, name(), user_specified_columns(), comment(), collation(), properties(), original_text(), plan(),
            allow_existing(), replace(), view_type(), view_schema_mode(), analyzed, std::move(functions));
    }
    bool same_parameters(const catalyst::LogicalPlan &logical_plan) const override {
        const auto &other = static_cast<const CreateViewCommand &>(logical_plan);
        return name() == other.name() && user_specified_columns() == other.user_specified_columns() && comment() == other.comment() && collation() == other.collation() && properties() == other.properties() &&
            original_text() == other.original_text() && plan()->fast_equals(*other.plan()) && allow_existing() == other.allow_existing() && replace() == other.replace() && view_type() == other.view_type() &&
            view_schema_mode() == other.view_schema_mode() && is_analyzed() == other.is_analyzed() && referred_temp_functions() == other.referred_temp_functions();
    }
    size_t parameter_hash() const override {
        // This includes hidden Product plans, never analysis caches or run state.
        size_t hash = std::hash<std::string>{}(table_description_detail::json(fields_.get<0>()));
        const auto add_text = [&](const std::optional<std::string> &text) { hash = hash * 31 + text.has_value(); if (text) hash = hash * 31 + std::hash<std::string>{}(*text); };
        for (const auto &column : user_specified_columns()) { hash = hash * 31 + std::hash<std::string>{}(column.first); add_text(column.second); }
        add_text(comment()); add_text(collation()); add_text(original_text());
        for (const auto &entry : properties()) { hash = hash * 31 + std::hash<std::string>{}(entry.first); hash = hash * 31 + std::hash<std::string>{}(entry.second); }
        hash = hash * 31 + plan()->hash_code(); hash = hash * 31 + allow_existing(); hash = hash * 31 + replace(); hash = hash * 31 + static_cast<size_t>(view_type());
        hash = hash * 31 + static_cast<size_t>(view_schema_mode()); hash = hash * 31 + is_analyzed();
        for (const auto &function : referred_temp_functions()) hash = hash * 31 + std::hash<std::string>{}(function);
        return hash;
    }
private:
    Fields fields_;
};
// Spark 4.0.1 command/views.scala:254-341. No schema/catalog work at construction.
class AlterViewAsCommand final : public AnalysisOnlyRunnableCommand {
    using StoredPlan = std::vector<cppgc::Member<const catalyst::LogicalPlan>>;
    using Fields = catalyst::PlanningFields<table_description_detail::IdentifierFields, std::string, StoredPlan, bool, std::vector<std::string>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct catalyst::NodeFactory<AlterViewAsCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::TableIdentifier name, std::string original_text, Ptr query,
            bool analyzed = false, std::vector<std::string> referred_functions = {}) {
        if (!query) throw std::invalid_argument("AlterViewAsCommand requires a query");
        return {capture_origin(), Fields(std::make_tuple(table_description_detail::store_identifier(std::move(name)), std::move(original_text),
            StoredPlan{access.member(query)}, analyzed, std::move(referred_functions)))};
    }
public:
    AlterViewAsCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AnalysisOnlyRunnableCommand(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    catalyst::TableIdentifier name() const { return table_description_detail::identifier(fields_.get<0>()); }
    const std::string &original_text() const { return fields_.get<1>(); }
    Ptr query() const { return children_to_analyze()[0]; }
    bool is_analyzed() const override { return fields_.get<3>(); }
    const std::vector<std::string> &referred_temp_functions() const { return fields_.get<4>(); }
    catalyst::PlanningChildrenView<const catalyst::LogicalPlan> children_to_analyze() const override { return this->member_view(fields_.get<2>()); }
    void Trace(cppgc::Visitor *visitor) const override { AnalysisOnlyRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr session) const override {
        const auto host = session ? session->view_command_host() : PlanningBorrow<const ViewCommandHost>{};
        if (!host) throw std::logic_error("view command LP has no enabled view catalog consumer");
        if (!is_analyzed()) throw UnsupportedQueryExecutionPath("view command requires completed analysis");
        const auto result = CollectedPlanResult::empty(output());
        host->alter_view_as(*this);
        return result;
    }
    std::string node_name() const override { return "AlterViewAsCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return table_description_detail::json(fields_.get<0>()) + ',' + quote_json(original_text()) + ',' + query()->as_code() + ',' + (is_analyzed() ? "true" : "false") + ',' + table_description_detail::json(referred_temp_functions()); }
    JsonFields json_fields() const override { return {{"name", table_description_detail::json(fields_.get<0>())}, {"originalText", quote_json(original_text())}, {"query", query()->to_json()},
        {"isAnalyzed", is_analyzed() ? "true" : "false"}, {"referredTempFunctions", table_description_detail::json(referred_temp_functions())}}; }
protected:
    Ptr saved_plan() const override { return query(); }
    Ptr with_saved_plan(Ptr replacement) const override {
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<AlterViewAsCommand>::make(access, name(), original_text(), replacement, is_analyzed(), referred_temp_functions());
    }
    Ptr with_analyzed_state(bool analyzed, std::vector<std::string> functions) const override {
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<AlterViewAsCommand>::make(access, name(), original_text(), query(), analyzed, std::move(functions));
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const AlterViewAsCommand &>(plan);
        return name() == other.name() && original_text() == other.original_text() && query()->fast_equals(*other.query()) && is_analyzed() == other.is_analyzed() && referred_temp_functions() == other.referred_temp_functions();
    }
    size_t parameter_hash() const override {
        size_t hash = (std::hash<std::string>{}(table_description_detail::json(fields_.get<0>())) * 31 + std::hash<std::string>{}(original_text())) * 31 + query()->hash_code();
        hash = hash * 31 + is_analyzed();
        for (const auto &function : referred_temp_functions()) hash = hash * 31 + std::hash<std::string>{}(function);
        return hash;
    }
private:
    Fields fields_;
};
} // namespace lemo::execution::command
