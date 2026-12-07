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
#include "lemo/execution/datasources/v2/data_source_v2_strategy.hpp"
#include "lemo/catalyst/expressions/v2_expression_builder.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/local_table_scan_exec.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/execution/command/executed_command_exec.hpp"
#include "lemo/execution/command/create_sql_function_command.hpp"
#include "lemo/execution/command/database_descriptions.hpp"
#include "lemo/execution/command/alter_view_schema_binding_command.hpp"
#include "lemo/execution/command/resolve_view_commands.hpp"
#include "lemo/execution/command/resolve_describe_function.hpp"
#include "lemo/catalyst/plans/logical/catalog_relation_descriptions.hpp"
#include "lemo/catalyst/plans/logical/v2_view_commands.hpp"
#include "lemo/execution/command/legacy_table_metadata_descriptions.hpp"
#include "lemo/execution/command/table_descriptions.hpp"
#include "lemo/execution/command/table_listing_descriptions.hpp"
#include "lemo/execution/command/legacy_function_descriptions.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/plans/logical/v2_function_commands.hpp"
#include "lemo/catalyst/plans/logical/resolved_function_plans.hpp"
#include "lemo/catalyst/catalog/functions/v1_function.hpp"
#include "lemo/execution/command/v2/create_variable_exec.hpp"
#include "lemo/execution/command/v2/drop_variable_exec.hpp"
#include "lemo/execution/command/v2/set_variable_exec.hpp"
#include "lemo/catalyst/plans/logical/set_variable.hpp"
#include "lemo/execution/datasources/v2/append_data_exec_v1.hpp"
#include "lemo/execution/datasources/v2/write_to_data_source_v2.hpp"
#include "lemo/execution/datasources/v2/write_to_data_source_v2_exec.hpp"
#include "lemo/execution/datasources/v2/overwrite_by_expression_exec_v1.hpp"
#include "lemo/execution/datasources/v2/existing_table_write_execs.hpp"
#include "lemo/execution/datasources/v2/merge_rows_exec.hpp"
#include "lemo/execution/datasources/v2/drop_index_exec.hpp"
#include "lemo/catalyst/plans/logical/create_index.hpp"
#include "lemo/execution/datasources/v2/create_index_exec.hpp"
#include "lemo/execution/datasources/v2/delete_from_table_exec.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/execution/datasources/v2/cache_table_exec.hpp"
#include "lemo/execution/datasources/v2/create_namespace_exec.hpp"
#include "lemo/execution/datasources/v2/create_table_exec.hpp"
#include "lemo/execution/datasources/v2/replace_table_exec.hpp"
#include "lemo/execution/datasources/v2/atomic_replace_table_exec.hpp"
#include "lemo/execution/datasources/v2/create_table_as_select_exec.hpp"
#include "lemo/execution/datasources/v2/atomic_create_table_as_select_exec.hpp"
#include "lemo/execution/datasources/v2/replace_table_as_select_exec.hpp"
#include "lemo/execution/datasources/v2/atomic_replace_table_as_select_exec.hpp"
#include "lemo/catalyst/plans/logical/v2_create_table_as_select.hpp"
#include "lemo/catalyst/plans/logical/v2_create_table_commands.hpp"
#include "lemo/execution/datasources/v2/describe_namespace_exec.hpp"
#include "lemo/execution/datasources/v2/describe_table_exec.hpp"
#include "lemo/execution/datasources/v2/describe_column_exec.hpp"
#include "lemo/execution/datasources/v2/show_namespaces_exec.hpp"
#include "lemo/execution/datasources/v2/show_tables_exec.hpp"
#include "lemo/execution/datasources/v2/show_tables_extended_exec.hpp"
#include "lemo/execution/datasources/v2/show_table_partition_exec.hpp"
#include "lemo/execution/datasources/v2/show_table_properties_exec.hpp"
#include "lemo/execution/datasources/v2/show_columns_exec.hpp"
#include "lemo/execution/datasources/v2/show_functions_exec.hpp"
#include "lemo/execution/datasources/v2/show_create_table_exec.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/common/identifier.hpp>
#include <algorithm>
#include "lemo/execution/datasources/v2/alter_namespace_set_properties_exec.hpp"
#include "lemo/execution/datasources/v2/alter_table_exec.hpp"
#include "lemo/catalyst/plans/logical/v2_alter_table_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_column_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_column_identity_commands.hpp"
#include "lemo/execution/datasources/v2/drop_table_exec.hpp"
#include "lemo/execution/datasources/v2/drop_namespace_exec.hpp"
#include "lemo/execution/datasources/v2/rename_table_exec.hpp"
#include "lemo/execution/datasources/v2/truncate_table_exec.hpp"
#include "lemo/execution/datasources/v2/refresh_table_exec.hpp"
#include "lemo/execution/datasources/v2/set_catalog_and_namespace_exec.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/execution/cache_manager.hpp"
#include "lemo/execution/columnar/in_memory_relation.hpp"
#include "lemo/catalyst/plans/logical/cache_table.hpp"
#include "lemo/catalyst/plans/logical/v2_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_catalog_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_describe_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_show_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_partition_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_control_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "lemo/catalyst/plans/logical/view.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
namespace lemo::execution::datasources::v2 {
catalyst::connector::filter::Predicate::Ptr DataSourceV2Strategy::translate_filter_v2(catalyst::Expression::Ptr expression) {
    return catalyst::translate_filter_v2(std::move(expression));
}

namespace c = catalyst;
namespace {
c::ColumnArray::Ptr convert_table_columns(PlanningOwnerAccess &access, const c::TableCatalog &catalog,
        const c::V2CreateTablePlan::Columns &definitions, const std::string &statement) {
    using Capability = c::TableCatalogCapability;
    const auto capabilities = catalog.capabilities();
    for (const auto &column : definitions) {
        if (column->default_value() && !capabilities.count(Capability::SUPPORT_COLUMN_DEFAULT_VALUE))
            throw UnsupportedQueryExecutionPath(statement + " catalog does not support column default values");
        if (column->generation_expression() || column->metadata().contains("GENERATION_EXPRESSION"))
            throw UnsupportedQueryExecutionPath(statement + " generated column validation is not available");
        if (column->metadata().contains("identity.start") && !column->identity_column_spec())
            throw UnsupportedQueryExecutionPath(statement + " identity columns require a typed identity specification");
        if (column->identity_column_spec() && !capabilities.count(Capability::SUPPORTS_CREATE_TABLE_WITH_IDENTITY_COLUMNS))
            throw UnsupportedQueryExecutionPath(statement + " catalog does not support identity columns");
    }

    c::ColumnArray::Values columns;
    columns.reserve(definitions.size());
    for (const auto &column : definitions) columns.push_back(column->to_v2_column(statement));
    return c::NodeFactory<c::ColumnArray>::make(access, std::move(columns));
}
class InvalidateWriteRelation final : public UnitFunction0 {
    friend struct c::NodeFactory<InvalidateWriteRelation>;
    struct GCArgs {
        cppgc::Member<const QueryExecutionSession> session;
        cppgc::Member<const c::DataSourceV2Relation> relation;
    };
    static GCArgs prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
            PlanningBorrow<const c::DataSourceV2Relation> relation) {
        return {access.member(session), access.member(relation)};
    }
public:
    InvalidateWriteRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnitFunction0(access), session_(args.session), relation_(args.relation) {}
    void Trace(cppgc::Visitor *visitor) const override {
        UnitFunction0::Trace(visitor);
        visitor->Trace(session_);
        visitor->Trace(relation_);
    }
    void apply() const override {
        auto access = c::CurrentAccess::get();
        const auto relation = access.local(relation_);
        if (!relation) return;
        const auto session = access.local(session_);
        session->cache_manager()->uncache_query(session, relation, true);
    }
private:
    cppgc::Member<const QueryExecutionSession> session_;
    cppgc::Member<const c::DataSourceV2Relation> relation_;
};
class InvalidateReplacedTable final : public InvalidateTableCacheFunction3 {
    friend struct c::NodeFactory<InvalidateReplacedTable>;
    struct GCArgs { cppgc::Member<const QueryExecutionSession> session; };
    static GCArgs prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session) {
        return {access.member(session)};
    }
public:
    InvalidateReplacedTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : InvalidateTableCacheFunction3(access), session_(args.session) {}
    void Trace(cppgc::Visitor *visitor) const override {
        InvalidateTableCacheFunction3::Trace(visitor);
        visitor->Trace(session_);
    }
    void apply(PlanningBorrow<const c::TableCatalog> catalog, c::Table::Ptr table,
            std::shared_ptr<const c::Identifier> identifier) const override {
        auto access = c::CurrentAccess::get();
        const auto session = access.local(session_);
        const auto plugin = access.cast<const c::CatalogPlugin>(catalog);
        const auto relation = c::DataSourceV2Relation::create(access, table, plugin, std::move(identifier));
        session->cache_manager()->uncache_query(session, relation, true);
    }
private:
    cppgc::Member<const QueryExecutionSession> session_;
};
class RefreshWriteRelation final : public UnitFunction0 {
    friend struct c::NodeFactory<RefreshWriteRelation>;
    struct GCArgs {
        cppgc::Member<const QueryExecutionSession> session;
        cppgc::Member<const c::DataSourceV2Relation> relation;
    };
    static GCArgs prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
            PlanningBorrow<const c::DataSourceV2Relation> relation) {
        return {access.member(session), access.member(relation)};
    }
public:
    RefreshWriteRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnitFunction0(access), session_(args.session), relation_(args.relation) {}
    void Trace(cppgc::Visitor *visitor) const override {
        UnitFunction0::Trace(visitor);
        visitor->Trace(session_);
        visitor->Trace(relation_);
    }
    void apply() const override {
        auto access = c::CurrentAccess::get();
        const auto session = access.local(session_);
        session->cache_manager()->recache_by_plan(session, access.local(relation_));
    }
private:
    cppgc::Member<const QueryExecutionSession> session_;
    cppgc::Member<const c::DataSourceV2Relation> relation_;
};
class RecacheResolvedTable final : public UnitFunction0 {
    friend struct c::NodeFactory<RecacheResolvedTable>;
    struct GCArgs {
        cppgc::Member<const QueryExecutionSession> session;
        cppgc::Member<const c::ResolvedTable> table;
    };
    static GCArgs prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
            PlanningBorrow<const c::ResolvedTable> table) {
        return {access.member(session), access.member(table)};
    }
public:
    RecacheResolvedTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnitFunction0(access), session_(args.session), table_(args.table) {}
    void Trace(cppgc::Visitor *visitor) const override {
        UnitFunction0::Trace(visitor);
        visitor->Trace(session_);
        visitor->Trace(table_);
    }
    void apply() const override {
        auto access = c::CurrentAccess::get();
        const auto session = access.local(session_);
        const auto table = access.local(table_);
        const auto plugin = access.cast<const c::CatalogPlugin>(table->catalog());
        const auto relation = c::DataSourceV2Relation::create(access, table->table(), plugin, table->identifier());
        session->cache_manager()->recache_by_plan(session, relation);
    }
private:
    cppgc::Member<const QueryExecutionSession> session_;
    cppgc::Member<const c::ResolvedTable> table_;
};
class UncacheDroppedTable final : public UnitFunction0 {
    friend struct c::NodeFactory<UncacheDroppedTable>;
    struct GCArgs {
        cppgc::Member<const QueryExecutionSession> session;
        std::vector<std::string> name;
    };
    static GCArgs prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
            const c::ResolvedIdentifier &resolved) {
        auto name = resolved.identifier()->name_space();
        name.insert(name.begin(), resolved.catalog()->name());
        name.push_back(resolved.identifier()->name());
        return {access.member(session), std::move(name)};
    }
public:
    UncacheDroppedTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnitFunction0(access), session_(args.session), name_(std::move(args.name)) {}
    void Trace(cppgc::Visitor *visitor) const override {
        UnitFunction0::Trace(visitor);
        visitor->Trace(session_);
    }
    void apply() const override {
        auto session = c::CurrentAccess::get().local(session_);
        session->cache_manager()->uncache_table_or_view(session, name_, true);
    }
private:
    cppgc::Member<const QueryExecutionSession> session_;
    std::vector<std::string> name_;
};
class UncacheRenamedTable final : public StorageLevelFunction0 {
    friend struct c::NodeFactory<UncacheRenamedTable>;
    struct GCArgs {
        cppgc::Member<const QueryExecutionSession> session;
        cppgc::Member<const c::ResolvedTable> table;
    };
    static GCArgs prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
            PlanningBorrow<const c::ResolvedTable> table) {
        return {access.member(session), access.member(table)};
    }
public:
    UncacheRenamedTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : StorageLevelFunction0(access), session_(args.session), table_(args.table) {}
    void Trace(cppgc::Visitor *visitor) const override {
        StorageLevelFunction0::Trace(visitor);
        visitor->Trace(session_);
        visitor->Trace(table_);
    }
    Result apply() const override {
        auto access = c::CurrentAccess::get();
        const auto session = access.local(session_);
        const auto table = access.local(table_);
        const auto plugin = access.cast<const c::CatalogPlugin>(table->catalog());
        const auto relation = c::DataSourceV2Relation::create(access, table->table(), plugin, table->identifier());
        const auto cache = session->cache_manager();
        const auto entry = cache->lookup_cached_data(session, relation);
        Result level;
        if (entry) level = entry->cached_representation()->cache_builder()->storage_level();
        cache->uncache_query(session, relation, true);
        return level;
    }
private:
    cppgc::Member<const QueryExecutionSession> session_;
    cppgc::Member<const c::ResolvedTable> table_;
};
class CacheRenamedTable final : public CacheTableFunction4 {
    friend struct c::NodeFactory<CacheRenamedTable>;
    struct GCArgs {};
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    CacheRenamedTable(PlanningOwnerAccess &access, GCArgs &&) noexcept : CacheTableFunction4(access) {}
    void apply(QueryExecutionSession::Ptr session, c::LogicalPlan::Ptr relation,
            std::optional<std::string> name, storage::StorageLevel::Ptr level) const override {
        session->cache_manager()->cache_query(session, relation, std::move(name), std::move(level));
    }
};
}
DataSourceV2Strategy::Candidates DataSourceV2Strategy::apply(const c::LogicalPlan::Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    if (!plan) throw std::invalid_argument("null DataSourceV2Strategy input");
    if (access.cast<const c::NoopCommand>(plan))
        return {c::NodeFactory<LocalTableScanExec>::make(access, SparkPlan::Attributes{})};
    const auto active_session = [] {
        const auto session = QueryExecutionSession::active_session();
        if (!session) throw UnsupportedQueryExecutionPath("V2 command strategy requires the active query Session");
        return session;
    };
    if (const auto create = access.cast<const c::CreateVariable>(plan)) {
        const auto identifier = access.cast<const c::ResolvedIdentifier>(create->child());
        if (!identifier || !create->resolved()) return {};
        return {c::NodeFactory<command::v2::CreateVariableExec>::make(access, active_session(), identifier,
            create->default_expr(), create->replace())};
    }
    if (const auto drop = access.cast<const c::DropVariable>(plan)) {
        const auto identifier = access.cast<const c::ResolvedIdentifier>(drop->child());
        if (!identifier) return {};
        return {c::NodeFactory<command::v2::DropVariableExec>::make(access, active_session(),
            identifier->identifier()->name(), drop->if_exists())};
    }
    if (const auto set = access.cast<const c::SetVariable>(plan)) {
        if (!set->resolved()) return {};
        std::vector<PlanningBorrow<const c::VariableReference>> variables;
        for (const auto &target : set->target_variables()) {
            const auto variable = access.cast<const c::VariableReference>(target);
            if (!variable) return {};
            variables.push_back(variable);
        }
        return {c::NodeFactory<command::v2::SetVariableExec>::make(access, active_session(),
            std::move(variables), plan_later(set->source_query()))};
    }
    if (const auto create = access.cast<const c::CreateUserDefinedFunction>(plan)) {
        const auto resolved = access.cast<const c::ResolvedIdentifier>(create->child());
        if (!resolved) return {};
        const auto catalog = resolved->catalog();
        const auto &identifier = resolved->identifier();
        const auto &database = identifier->name_space();
        if (!c::CatalogV2Util::is_session_catalog(catalog) || database.size() != 1)
            throw UnsupportedQueryExecutionPath("CREATE FUNCTION requires a qualified function in the session catalog");
        const auto session = active_session();
        const auto logical_command = command::CreateUserDefinedFunctionCommand::create(
            c::FunctionIdentifier(identifier->name(), database.front(), catalog->name()),
            create->input_param_text(), create->return_type_text(), create->expr_text(), create->query_text(),
            create->comment(), create->is_deterministic(), create->contains_sql(), create->language(),
            create->is_table_func(), false, create->ignore_if_exists(), create->replace());
        const auto runnable = access.cast<const command::RunnableCommand>(logical_command);
        if (!runnable) throw std::logic_error("SQL function factory returned a non-runnable command");
        return {c::NodeFactory<command::ExecutedCommandExec>::make(access, runnable, session)};
    }
    if (const auto create = access.cast<const c::CreateFunction>(plan)) {
        const auto resolved = access.cast<const c::ResolvedIdentifier>(create->child());
        if (!resolved) return {};
        const auto catalog = resolved->catalog();
        if (!catalog || !c::CatalogV2Util::is_session_catalog(catalog))
            throw UnsupportedQueryExecutionPath("CreateFunction requires the V1 session function catalog");
        const auto &identifier = resolved->identifier();
        const auto &names = identifier->name_space();
        if (names.size() != 1)
            throw UnsupportedQueryExecutionPath("CreateFunction requires a qualified V1 function database");
        const auto session = active_session();
        const auto command = c::NodeFactory<command::CreateFunctionCommand>::make(access,
            c::FunctionIdentifier(identifier->name(), names.front(), catalog->name()),
            create->function_class_name(), create->resources(), false, create->if_exists(), create->replace());
        return {c::NodeFactory<command::ExecutedCommandExec>::make(access, command, session)};
    }
    if (const auto drop = access.cast<const c::DropFunction>(plan)) {
        const auto resolved = access.cast<const c::ResolvedPersistentFunc>(drop->child());
        if (!resolved) return {};
        const auto catalog = access.cast<const c::CatalogPlugin>(resolved->catalog());
        if (!catalog || !c::CatalogV2Util::is_session_catalog(catalog))
            throw UnsupportedQueryExecutionPath("DropFunction requires the V1 session function catalog");
        const auto &identifier = resolved->identifier();
        const auto &names = identifier->name_space();
        if (names.size() != 1)
            throw UnsupportedQueryExecutionPath("DropFunction requires a qualified V1 function database");
        const auto session = active_session();
        const auto command = c::NodeFactory<command::DropFunctionCommand>::make(access,
            c::FunctionIdentifier(identifier->name(), names.front(), catalog->name()), drop->if_exists(), false);
        return {c::NodeFactory<command::ExecutedCommandExec>::make(access, command, session)};
    }
    if (const auto describe = access.cast<const c::DescribeFunction>(plan)) {
        const auto lowered = command::lower_describe_function(*describe);
        if (!lowered) return {};
        return {c::NodeFactory<command::ExecutedCommandExec>::make(access, lowered, active_session())};
    }
    if (const auto refresh = access.cast<const c::RefreshFunction>(plan)) {
        const auto resolved = access.cast<const c::ResolvedPersistentFunc>(refresh->child());
        if (!resolved) return {};
        const auto catalog = access.cast<const c::CatalogPlugin>(resolved->catalog());
        if (!catalog || !c::CatalogV2Util::is_session_catalog(catalog))
            throw UnsupportedQueryExecutionPath("RefreshFunction requires the V1 session function catalog");
        const auto &identifier = resolved->identifier();
        const auto &names = identifier->name_space();
        if (names.size() != 1)
            throw UnsupportedQueryExecutionPath("RefreshFunction requires a qualified V1 function database");
        const auto session = active_session();
        const auto command = c::NodeFactory<command::RefreshFunctionCommand>::make(access,
            std::optional<std::string>(names.front()), identifier->name());
        return {c::NodeFactory<command::ExecutedCommandExec>::make(access, command, session)};
    }
    if (const auto analyze = access.cast<const c::AnalyzeTables>(plan)) {
        const auto resolved = access.cast<const c::ResolvedNamespace>(analyze->namespace_plan());
        if (!resolved) return {};
        const auto session = active_session();
        const auto catalog = resolved->catalog();
        const auto manager = session->analyzer()->catalog_manager();
        if (!c::CatalogV2Util::is_session_catalog(catalog) ||
            manager->settings()->v2_session_catalog_implementation() != "builtin")
            throw UnsupportedQueryExecutionPath("ANALYZE TABLES requires the built-in V1 session catalog");
        if (resolved->name_space().size() != 1)
            throw UnsupportedQueryExecutionPath("ANALYZE TABLES requires one database in the session catalog");
        const auto command = c::NodeFactory<command::AnalyzeTablesCommand>::make(access,
            std::optional<std::string>(resolved->name_space().front()), analyze->no_scan());
        return {c::NodeFactory<command::ExecutedCommandExec>::make(access, command, session)};
    }
    if (const auto show = access.cast<const c::ShowViews>(plan)) {
        const auto resolved = access.cast<const c::ResolvedNamespace>(show->namespace_plan());
        if (!resolved) return {};
        if (!c::CatalogV2Util::is_session_catalog(resolved->catalog()) || resolved->name_space().size() != 1)
            throw UnsupportedQueryExecutionPath("SHOW VIEWS requires one database in the session catalog");
        const auto session = active_session();
        const auto command = c::NodeFactory<command::ShowViewsCommand>::make(access,
            resolved->name_space().front(), show->pattern(), show->output());
        return {c::NodeFactory<command::ExecutedCommandExec>::make(access, command, session)};
    }
    if (const auto drop_view = access.cast<const c::DropView>(plan)) {
        const auto resolved = access.cast<const c::ResolvedIdentifier>(drop_view->child());
        if (!resolved) return {};
        const auto catalog = resolved->catalog();
        const auto &identifier = resolved->identifier();
        if (access.cast<const c::FakeSystemCatalog>(catalog)) {
            const auto session = active_session();
            const auto command = c::NodeFactory<command::DropTempViewCommand>::make(access, identifier);
            return {c::NodeFactory<command::ExecutedCommandExec>::make(access, command, session)};
        }
        const auto &names = identifier->name_space();
        if (!c::CatalogV2Util::is_session_catalog(catalog) || names.size() != 1)
            throw UnsupportedQueryExecutionPath("DROP VIEW requires a qualified view in the session catalog");
        const auto session = active_session();
        const auto command = c::NodeFactory<command::DropTableCommand>::make(access,
            c::TableIdentifier(identifier->name(), names.front(), catalog->name()), drop_view->if_exists(), true, false);
        return {c::NodeFactory<command::ExecutedCommandExec>::make(access, command, session)};
    }
    if (const auto alter = access.cast<const c::AlterViewSchemaBinding>(plan)) {
        const auto identifier = command::legacy_view_identifier(alter->child());
        if (!identifier) return {};
        const auto session = active_session();
        const auto command = c::NodeFactory<command::AlterViewSchemaBindingCommand>::make(access, *identifier, alter->view_schema_mode());
        return {c::NodeFactory<command::ExecutedCommandExec>::make(access, command, session)};
    }
    if (const auto set_view = access.cast<const c::SetViewProperties>(plan)) {
        const auto identifier = command::legacy_view_identifier(set_view->child());
        if (!identifier) return {};
        const auto session = active_session();
        const auto command = c::NodeFactory<command::AlterTableSetPropertiesCommand>::make(access, *identifier, set_view->properties(), true);
        return {c::NodeFactory<command::ExecutedCommandExec>::make(access, command, session)};
    }
    if (const auto unset_view = access.cast<const c::UnsetViewProperties>(plan)) {
        const auto identifier = command::legacy_view_identifier(unset_view->child());
        if (!identifier) return {};
        const auto session = active_session();
        const auto command = c::NodeFactory<command::AlterTableUnsetPropertiesCommand>::make(access, *identifier, unset_view->property_keys(), unset_view->if_exists(), true);
        return {c::NodeFactory<command::ExecutedCommandExec>::make(access, command, session)};
    }
    if (const auto write = access.cast<const WriteToDataSourceV2>(plan)) {
        const auto session = active_session();
        const auto invalidate = c::NodeFactory<InvalidateWriteRelation>::make(access, session, write->relation());
        return {c::NodeFactory<WriteToDataSourceV2Exec>::make(access, session, write->batch_write(),
            invalidate, write->custom_metrics(), plan_later(write->query()))};
    }
    if (const auto append = access.cast<const c::AppendData>(plan)) {
        const auto relation = access.cast<const c::DataSourceV2Relation>(append->table());
        const auto write = append->write();
        if (!relation || !write) return {};
        const auto session = active_session();
        const auto refresh = c::NodeFactory<RefreshWriteRelation>::make(access, session, relation);
        const auto table = access.cast<const c::SupportsWrite>(relation->table());
        if (table && relation->table()->capabilities().count(c::TableCapability::V1_BATCH_WRITE)) {
            const auto legacy = access.cast<const c::connector::V1Write>(write);
            const auto analyzed = append->analyzed_query();
            if (!legacy || !analyzed)
                throw UnsupportedQueryExecutionPath("V1 append requires a V1Write and its analyzed query");
            return {c::NodeFactory<AppendDataExecV1>::make(access, session, table, *analyzed, refresh, legacy)};
        }
        const auto query = c::NodeFactory<PlanLater>::make(access, append->query());
        return {c::NodeFactory<AppendDataExec>::make(access, session, refresh, write, query)};
    }
    if (const auto overwrite = access.cast<const c::OverwriteByExpression>(plan)) {
        const auto relation = access.cast<const c::DataSourceV2Relation>(overwrite->table());
        const auto write = overwrite->write();
        if (!relation || !write) return {};
        const auto session = active_session();
        const auto refresh = c::NodeFactory<RefreshWriteRelation>::make(access, session, relation);
        const auto table = access.cast<const c::SupportsWrite>(relation->table());
        if (table && relation->table()->capabilities().count(c::TableCapability::V1_BATCH_WRITE)) {
            const auto legacy = access.cast<const c::connector::V1Write>(write);
            const auto analyzed = overwrite->analyzed_query();
            if (!legacy || !analyzed)
                throw UnsupportedQueryExecutionPath("V1 overwrite requires a V1Write and its analyzed query");
            return {c::NodeFactory<OverwriteByExpressionExecV1>::make(access, session, table,
                *analyzed, refresh, legacy)};
        }
        return {c::NodeFactory<OverwriteByExpressionExec>::make(access, session, refresh, write,
            c::NodeFactory<PlanLater>::make(access, overwrite->query()))};
    }
    if (const auto overwrite = access.cast<const c::OverwritePartitionsDynamic>(plan)) {
        const auto relation = access.cast<const c::DataSourceV2Relation>(overwrite->table());
        const auto write = overwrite->write();
        if (!relation || !write) return {};
        const auto session = active_session();
        const auto refresh = c::NodeFactory<RefreshWriteRelation>::make(access, session, relation);
        return {c::NodeFactory<OverwritePartitionsDynamicExec>::make(access, session, refresh, write,
            c::NodeFactory<PlanLater>::make(access, overwrite->query()))};
    }
    if (const auto command = access.cast<const c::ReplaceData>(plan)) {
        const auto target = access.cast<const c::DataSourceV2Relation>(command->table());
        const auto original = access.cast<const c::DataSourceV2Relation>(command->original_table());
        const auto write = command->write();
        if (!target || !original || !write) return {};
        const auto session = active_session();
        const auto refresh = c::NodeFactory<RefreshWriteRelation>::make(access, session, original);
        const auto query = c::NodeFactory<PlanLater>::make(access, command->query());
        return {c::NodeFactory<ReplaceDataExec>::make(access, session, refresh,
            command->projections(), write, query)};
    }
    if (const auto command = access.cast<const c::WriteDelta>(plan)) {
        const auto target = access.cast<const c::DataSourceV2Relation>(command->table());
        const auto original = access.cast<const c::DataSourceV2Relation>(command->original_table());
        const auto write = command->write();
        if (!target || !original || !write) return {};
        const auto session = active_session();
        const auto refresh = c::NodeFactory<RefreshWriteRelation>::make(access, session, original);
        const auto query = c::NodeFactory<PlanLater>::make(access, command->query());
        return {c::NodeFactory<WriteDeltaExec>::make(access, session, refresh,
            command->projections(), write, query)};
    }
    if (const auto removal = access.cast<const c::DeleteFromTable>(plan)) {
        const auto scan = access.cast<const c::DataSourceV2ScanRelation>(removal->table());
        if (!scan) return {};
        const auto original = removal->condition();
        if (c::SubqueryExpression<c::LogicalPlan>::has_subquery(*original))
            throw UnsupportedQueryExecutionPath("DELETE by condition does not support subqueries");
        const auto normalized = c::LogicalPlan::normalize_expressions(original, scan->output());
        c::SupportsDeleteV2::Predicates filters;
        for (const auto &term : c::PredicateHelper::split_conjunctive_predicates(normalized)) {
            const auto filter = translate_filter_v2(term);
            if (!filter) throw UnsupportedQueryExecutionPath("DELETE condition cannot be translated to connector filters");
            filters.push_back(filter);
        }
        const auto relation = scan->relation();
        const auto session = active_session();
        const auto refresh = c::NodeFactory<RefreshWriteRelation>::make(access, session, relation);
        if (const auto table = access.cast<const c::SupportsDeleteV2>(relation->table())) {
            if (!table->can_delete_where(filters))
                throw UnsupportedQueryExecutionPath("Table cannot delete using the translated filters");
            const auto predicates = c::NodeFactory<c::connector::filter::PredicateArray>::make(access, std::move(filters));
            return {c::NodeFactory<DeleteFromTableExec>::make(access, session, table, predicates, refresh)};
        }
        const auto table = access.cast<const c::TruncatableTable>(relation->table());
        const auto literal = access.cast<const c::Literal>(original);
        if (table && literal && literal->data_type() == duckdb::LogicalType::BOOLEAN &&
                literal->value() == duckdb::Value::BOOLEAN(true))
            return {c::NodeFactory<TruncateTableExec>::make(access, session, table, refresh)};
        throw UnsupportedQueryExecutionPath("Table does not support DELETE");
    }
    if (const auto removal = access.cast<const c::DeleteFromTableWithFilters>(plan)) {
        const auto relation = access.cast<const c::DataSourceV2Relation>(removal->table());
        if (!relation) return {};
        const auto table = access.cast<const c::SupportsDeleteV2>(relation->table());
        if (!table) throw UnsupportedQueryExecutionPath("Filtered DELETE requires a deletable table");
        const auto session = active_session();
        const auto refresh = c::NodeFactory<RefreshWriteRelation>::make(access, session, relation);
        const auto filters = c::NodeFactory<c::connector::filter::PredicateArray>::make(access, removal->condition());
        return {c::NodeFactory<DeleteFromTableExec>::make(access, session, table, filters, refresh)};
    }
    if (const auto merge = access.cast<const c::MergeRows>(plan)) {
        return {c::NodeFactory<MergeRowsExec>::make(access, merge->is_source_row_present(),
            merge->is_target_row_present(), merge->matched_instructions(), merge->not_matched_instructions(),
            merge->not_matched_by_source_instructions(), merge->check_cardinality(), merge->output(),
            c::NodeFactory<PlanLater>::make(access, merge->child()))};
    }
    if (const auto index = access.cast<const c::CreateIndex>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(index->table());
        if (!resolved) return {};
        const auto table = access.cast<const c::index::SupportsIndex>(resolved->table());
        if (!table) throw UnsupportedQueryExecutionPath("CREATE INDEX requires index support");
        CreateIndexExec::Columns columns;
        for (const auto &[field, properties] : index->columns()) {
            if (!field->resolved()) return {};
            columns.emplace_back(c::NodeFactory<c::connector::FieldReference>::make(access, field->name()), properties);
        }
        return {c::NodeFactory<CreateIndexExec>::make(access, active_session(), table, index->index_name(),
            index->index_type(), index->ignore_if_exists(), std::move(columns), index->properties())};
    }
    if (const auto index = access.cast<const c::DropIndex>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(index->table());
        if (!resolved) return {};
        const auto table = access.cast<const c::index::SupportsIndex>(resolved->table());
        if (!table) throw UnsupportedQueryExecutionPath("DROP INDEX requires index support");
        return {c::NodeFactory<DropIndexExec>::make(access, active_session(), table,
            index->index_name(), index->ignore_if_not_exists())};
    }
    if (const auto set = access.cast<const c::SetCatalogAndNamespace>(plan)) {
        const auto resolved = access.cast<const c::ResolvedNamespace>(set->child());
        if (!resolved) return {};
        const auto session = active_session();
        const auto analyzer = session->analyzer();
        if (!analyzer)
            throw UnsupportedQueryExecutionPath("USE requires the active Session analyzer and catalog manager");
        std::optional<std::vector<std::string>> name_space;
        if (!resolved->name_space().empty()) name_space = resolved->name_space();
        return {c::NodeFactory<SetCatalogAndNamespaceExec>::make(access, session,
            analyzer->catalog_manager(), std::optional<std::string>(resolved->catalog()->name()),
            std::move(name_space))};
    }
    if (const auto create = access.cast<const c::CreateNamespace>(plan)) {
        const auto resolved = access.cast<const c::ResolvedNamespace>(create->name());
        if (!resolved) return {};
        const auto catalog = access.cast<const c::SupportsNamespaces>(resolved->catalog());
        if (!catalog)
            throw UnsupportedQueryExecutionPath("CREATE NAMESPACE requires a catalog that supports namespaces");
        const auto &properties = create->properties();
        const auto location = properties.find(c::SupportsNamespaces::PROP_LOCATION);
        if (location != properties.end() && location->second.empty())
            throw std::invalid_argument("CREATE NAMESPACE location must not be empty");
        return {c::NodeFactory<CreateNamespaceExec>::make(access, active_session(), catalog,
            resolved->name_space(), create->if_not_exists(), properties)};
    }
    if (const auto describe = access.cast<const c::DescribeRelation>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(describe->relation());
        if (!resolved) return {};
        if (!describe->partition_spec().empty())
            throw UnsupportedQueryExecutionPath("DESCRIBE TABLE PARTITION is not supported for V2 tables");
        return {c::NodeFactory<DescribeTableExec>::make(access, active_session(), describe->output(),
            resolved->table(), describe->is_extended())};
    }
    if (const auto describe = access.cast<const c::DescribeColumn>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(describe->relation());
        if (!resolved) return {};
        const auto column = access.cast<const c::Attribute>(describe->column());
        if (!column)
            throw UnsupportedQueryExecutionPath("DESCRIBE TABLE COLUMN does not support nested fields");
        return {c::NodeFactory<DescribeColumnExec>::make(access, active_session(), describe->output(),
            column, describe->is_extended(), resolved->table())};
    }
    if (const auto add = access.cast<const c::AddPartitions>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(add->table());
        if (!resolved) return {};
        const auto table = access.cast<const c::SupportsPartitionManagement>(resolved->table());
        if (!table) return {};
        std::vector<PlanningBorrow<const c::ResolvedPartitionSpec>> partitions;
        const auto parts = add->parts();
        partitions.reserve(parts.size());
        for (const auto &part : parts) {
            const auto partition = access.cast<const c::ResolvedPartitionSpec>(part);
            if (!partition) return {};
            partitions.push_back(partition);
        }
        const auto session = active_session();
        const auto recache = c::NodeFactory<RecacheResolvedTable>::make(access, session, resolved);
        return {c::NodeFactory<AddPartitionExec>::make(access, session, table,
            std::move(partitions), add->if_not_exists(), recache)};
    }
    if (const auto drop = access.cast<const c::DropPartitions>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(drop->table());
        if (!resolved) return {};
        const auto table = access.cast<const c::SupportsPartitionManagement>(resolved->table());
        if (!table) return {};
        std::vector<PlanningBorrow<const c::ResolvedPartitionSpec>> partitions;
        const auto parts = drop->parts();
        partitions.reserve(parts.size());
        for (const auto &part : parts) {
            const auto partition = access.cast<const c::ResolvedPartitionSpec>(part);
            if (!partition) return {};
            partitions.push_back(partition);
        }
        const auto session = active_session();
        const auto recache = c::NodeFactory<RecacheResolvedTable>::make(access, session, resolved);
        return {c::NodeFactory<DropPartitionExec>::make(access, session, table,
            std::move(partitions), drop->if_exists(), drop->purge(), recache)};
    }
    if (const auto rename = access.cast<const c::RenamePartitions>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(rename->table());
        if (!resolved) return {};
        const auto table = access.cast<const c::SupportsPartitionManagement>(resolved->table());
        if (!table) return {};
        const auto from = access.cast<const c::ResolvedPartitionSpec>(rename->from());
        const auto to = access.cast<const c::ResolvedPartitionSpec>(rename->to());
        if (!from || !to) return {};
        const auto session = active_session();
        const auto recache = c::NodeFactory<RecacheResolvedTable>::make(access, session, resolved);
        return {c::NodeFactory<RenamePartitionExec>::make(access, session, table, from, to, recache)};
    }
    if (const auto truncate = access.cast<const c::TruncatePartition>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(truncate->table());
        if (!resolved) return {};
        const auto table = access.cast<const c::SupportsPartitionManagement>(resolved->table());
        if (!table)
            throw UnsupportedQueryExecutionPath("TRUNCATE PARTITION requires partition management support");
        const auto partition = access.cast<const c::ResolvedPartitionSpec>(truncate->partition_spec());
        if (!partition) return {};
        const auto session = active_session();
        const auto recache = c::NodeFactory<RecacheResolvedTable>::make(access, session, resolved);
        return {c::NodeFactory<TruncatePartitionExec>::make(access, session, table, partition, recache)};
    }
    if (const auto truncate = access.cast<const c::TruncateTable>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(truncate->child());
        if (!resolved) return {};
        const auto table = access.cast<const c::TruncatableTable>(resolved->table());
        if (!table) throw UnsupportedQueryExecutionPath("TRUNCATE TABLE requires a truncatable table");
        const auto session = active_session();
        const auto recache = c::NodeFactory<RecacheResolvedTable>::make(access, session, resolved);
        return {c::NodeFactory<TruncateTableExec>::make(access, session, table, recache)};
    }
    if (const auto show = access.cast<const c::ShowCreateTable>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(show->child());
        if (!resolved) return {};
        if (show->as_serde())
            throw UnsupportedQueryExecutionPath("SHOW CREATE TABLE AS SERDE is not supported for V2 tables");
        return {c::NodeFactory<ShowCreateTableExec>::make(access, active_session(), show->output(), resolved)};
    }
    if (const auto show = access.cast<const c::ShowFunctions>(plan)) {
        const auto resolved = access.cast<const c::ResolvedNamespace>(show->namespace_plan());
        if (!resolved) return {};
        const auto catalog = access.cast<const c::FunctionCatalog>(resolved->catalog());
        if (!catalog)
            throw UnsupportedQueryExecutionPath("SHOW FUNCTIONS requires a function catalog");
        return {c::NodeFactory<ShowFunctionsExec>::make(access, active_session(), show->output(),
            catalog, resolved->name_space(), show->user_scope(), show->system_scope(), show->pattern())};
    }
    if (const auto show = access.cast<const c::ShowColumns>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(show->child());
        if (!resolved) return {};
        const auto session = active_session();
        if (const auto &name_space = show->namespace_parts()) {
            const auto conf = session->sql_conf();
            if (!conf) throw UnsupportedQueryExecutionPath("SHOW COLUMNS requires the Session name resolver");
            const auto &actual = resolved->identifier()->name_space();
            const bool sensitive = conf->case_sensitive_analysis();
            if (!std::equal(name_space->begin(), name_space->end(), actual.begin(), actual.end(),
                    [sensitive](const std::string &left, const std::string &right) {
                        return sensitive ? left == right : duckdb::Identifier(left) == duckdb::Identifier(right);
                    }))
                throw UnsupportedQueryExecutionPath("SHOW COLUMNS namespace differs from the resolved table namespace");
        }
        return {c::NodeFactory<ShowColumnsExec>::make(access, session, show->output(), resolved)};
    }
    if (const auto analyze = access.cast<const c::AnalyzeTable>(plan)) {
        if (access.cast<const c::ResolvedTable>(analyze->child()))
            throw UnsupportedQueryExecutionPath("ANALYZE TABLE is not supported for V2 tables");
    }
    if (const auto command = access.cast<const c::SetTableSerDeProperties>(plan)) {
        if (access.cast<const c::ResolvedTable>(command->child()))
            throw UnsupportedQueryExecutionPath("ALTER TABLE SET SERDE PROPERTIES is not supported for V2 tables");
    }
    if (const auto command = access.cast<const c::RecoverPartitions>(plan)) {
        if (access.cast<const c::ResolvedTable>(command->child()))
            throw UnsupportedQueryExecutionPath("ALTER TABLE RECOVER PARTITIONS is not supported for V2 tables");
    }
    if (const auto command = access.cast<const c::LoadData>(plan)) {
        if (access.cast<const c::ResolvedTable>(command->child()))
            throw UnsupportedQueryExecutionPath("LOAD DATA is not supported for V2 tables");
    }
    if (const auto repair = access.cast<const c::RepairTable>(plan)) {
        if (access.cast<const c::ResolvedTable>(repair->child()))
            throw UnsupportedQueryExecutionPath("REPAIR TABLE is not supported for V2 tables");
    }
    if (const auto analyze = access.cast<const c::AnalyzeColumn>(plan)) {
        if (access.cast<const c::ResolvedTable>(analyze->child()))
            throw UnsupportedQueryExecutionPath("ANALYZE TABLE is not supported for V2 tables");
    }
    if (const auto show = access.cast<const c::ShowTableProperties>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(show->table());
        if (!resolved) return {};
        return {c::NodeFactory<ShowTablePropertiesExec>::make(access, active_session(), show->output(),
            resolved->table(), resolved->name(), show->property_key())};
    }
    if (const auto show = access.cast<const c::ShowPartitions>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(show->table());
        if (!resolved) return {};
        const auto table = access.cast<const c::SupportsPartitionManagement>(resolved->table());
        if (!table) return {};
        std::optional<PlanningBorrow<const c::ResolvedPartitionSpec>> partition;
        if (const auto pattern = show->pattern()) {
            const auto spec = access.cast<const c::ResolvedPartitionSpec>(*pattern);
            if (!spec) return {};
            partition = spec;
        }
        return {c::NodeFactory<ShowPartitionsExec>::make(access, active_session(), show->output(),
            resolved->catalog(), table, partition)};
    }
    if (const auto show = access.cast<const c::ShowTablePartition>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(show->table());
        if (!resolved) return {};
        const auto table = access.cast<const c::SupportsPartitionManagement>(resolved->table());
        if (!table)
            throw UnsupportedQueryExecutionPath("SHOW TABLE PARTITION requires partition management support");
        const auto partition = access.cast<const c::ResolvedPartitionSpec>(show->partition_spec());
        if (!partition) return {};
        return {c::NodeFactory<ShowTablePartitionExec>::make(access, active_session(), show->output(),
            resolved->catalog(), resolved->identifier(), table, partition)};
    }
    if (const auto show = access.cast<const c::ShowTablesExtended>(plan)) {
        const auto resolved = access.cast<const c::ResolvedNamespace>(show->namespace_plan());
        if (!resolved) return {};
        const auto catalog = access.cast<const c::TableCatalog>(resolved->catalog());
        if (!catalog)
            throw UnsupportedQueryExecutionPath("SHOW TABLE EXTENDED requires a table catalog");
        return {c::NodeFactory<ShowTablesExtendedExec>::make(access, active_session(), show->output(),
            catalog, resolved->name_space(), show->pattern())};
    }
    if (const auto show = access.cast<const c::ShowTables>(plan)) {
        const auto resolved = access.cast<const c::ResolvedNamespace>(show->namespace_plan());
        if (!resolved) return {};
        const auto catalog = access.cast<const c::TableCatalog>(resolved->catalog());
        if (!catalog)
            throw UnsupportedQueryExecutionPath("SHOW TABLES requires a table catalog");
        return {c::NodeFactory<ShowTablesExec>::make(access, active_session(), show->output(),
            catalog, resolved->name_space(), show->pattern())};
    }
    if (const auto show = access.cast<const c::ShowNamespaces>(plan)) {
        const auto resolved = access.cast<const c::ResolvedNamespace>(show->namespace_plan());
        if (!resolved) return {};
        const auto catalog = access.cast<const c::SupportsNamespaces>(resolved->catalog());
        if (!catalog)
            throw UnsupportedQueryExecutionPath("SHOW NAMESPACES requires a catalog that supports namespaces");
        return {c::NodeFactory<ShowNamespacesExec>::make(access, active_session(), show->output(),
            catalog, resolved->name_space(), show->pattern())};
    }
    if (const auto describe = access.cast<const c::DescribeNamespace>(plan)) {
        const auto resolved = access.cast<const c::ResolvedNamespace>(describe->namespace_plan());
        if (!resolved) return {};
        const auto catalog = access.cast<const c::SupportsNamespaces>(resolved->catalog());
        if (!catalog)
            throw UnsupportedQueryExecutionPath("DESCRIBE NAMESPACE requires a catalog that supports namespaces");
        return {c::NodeFactory<DescribeNamespaceExec>::make(access, active_session(), describe->output(),
            catalog, resolved->name_space(), describe->extended())};
    }
    if (access.cast<const c::SetTableProperties>(plan) || access.cast<const c::UnsetTableProperties>(plan) ||
            access.cast<const c::CommentOnTable>(plan) || access.cast<const c::AddColumns>(plan) ||
            access.cast<const c::DropColumns>(plan) || access.cast<const c::RenameColumn>(plan) ||
            access.cast<const c::AlterColumns>(plan) || access.cast<const c::ReplaceColumns>(plan) ||
            access.cast<const c::AlterTableCollation>(plan) || access.cast<const c::SetTableLocation>(plan) ||
            access.cast<const c::AlterTableClusterBy>(plan)) {
        const auto alter = access.cast<const c::AlterTableCommand>(plan);
        if (!alter->resolved()) return {};
        const auto resolved = access.cast<const c::ResolvedTable>(alter->table());
        if (!resolved) return {};
        return {c::NodeFactory<AlterTableExec>::make(access, active_session(), resolved->catalog(),
            resolved->identifier(), alter->changes())};
    }
    if (const auto set = access.cast<const c::SetNamespaceProperties>(plan)) {
        const auto resolved = access.cast<const c::ResolvedNamespace>(set->namespace_plan());
        if (!resolved) return {};
        const auto catalog = access.cast<const c::SupportsNamespaces>(resolved->catalog());
        if (!catalog)
            throw UnsupportedQueryExecutionPath("SET NAMESPACE PROPERTIES requires a catalog that supports namespaces");
        return {c::NodeFactory<AlterNamespaceSetPropertiesExec>::make(access, active_session(), catalog,
            resolved->name_space(), set->properties())};
    }
    if (const auto comment = access.cast<const c::CommentOnNamespace>(plan)) {
        const auto resolved = access.cast<const c::ResolvedNamespace>(comment->child());
        if (!resolved) return {};
        const auto catalog = access.cast<const c::SupportsNamespaces>(resolved->catalog());
        if (!catalog)
            throw UnsupportedQueryExecutionPath("COMMENT ON NAMESPACE requires a catalog that supports namespaces");
        return {c::NodeFactory<AlterNamespaceSetPropertiesExec>::make(access, active_session(), catalog,
            resolved->name_space(), std::map<std::string, std::string>{
                {c::SupportsNamespaces::PROP_COMMENT, comment->comment()}})};
    }
    if (const auto drop = access.cast<const c::DropNamespace>(plan)) {
        const auto resolved = access.cast<const c::ResolvedNamespace>(drop->namespace_plan());
        if (!resolved) return {};
        return {c::NodeFactory<DropNamespaceExec>::make(access, active_session(), resolved->catalog(),
            resolved->name_space(), drop->if_exists(), drop->cascade())};
    }
    if (const auto create = access.cast<const c::CreateTable>(plan)) {
        const auto resolved = access.cast<const c::ResolvedIdentifier>(create->name());
        const auto specification = create->table_spec();
        const auto *spec = std::get_if<c::TableSpec::Ptr>(&specification);
        if (!resolved || !spec || !create->resolved()) return {};

        const auto catalog = access.cast<const c::TableCatalog>(resolved->catalog());
        if (!catalog) throw UnsupportedQueryExecutionPath("CREATE TABLE requires a table catalog");
        const auto &location = (*spec)->location();
        if (location && !location->empty() && location->front() == '/')
            throw UnsupportedQueryExecutionPath("CREATE TABLE requires a qualified URI for an absolute location");

        const auto columns = convert_table_columns(access, *catalog, create->columns(), "CREATE TABLE");
        return {c::NodeFactory<CreateTableExec>::make(access, active_session(), catalog, resolved->identifier(),
            columns, create->partitioning(), *spec,
            create->ignore_if_exists())};
    }
    if (const auto replace = access.cast<const c::ReplaceTable>(plan)) {
        const auto resolved = access.cast<const c::ResolvedIdentifier>(replace->name());
        const auto specification = replace->table_spec();
        const auto *spec = std::get_if<c::TableSpec::Ptr>(&specification);
        if (!resolved || !spec || !replace->resolved()) return {};

        const auto catalog = access.cast<const c::TableCatalog>(resolved->catalog());
        if (!catalog) throw UnsupportedQueryExecutionPath("REPLACE TABLE requires a table catalog");
        const auto &location = (*spec)->location();
        if (location && !location->empty() && location->front() == '/')
            throw UnsupportedQueryExecutionPath("REPLACE TABLE requires a qualified URI for an absolute location");

        const auto columns = convert_table_columns(access, *catalog, replace->columns(), "REPLACE TABLE");
        const auto session = active_session();
        const auto invalidate = c::NodeFactory<InvalidateReplacedTable>::make(access, session);
        if (const auto staging = access.cast<const c::StagingTableCatalog>(resolved->catalog())) {
            return {c::NodeFactory<AtomicReplaceTableExec>::make(access, session, staging,
                resolved->identifier(), columns, replace->partitioning(), *spec, replace->or_create(), invalidate)};
        }
        return {c::NodeFactory<ReplaceTableExec>::make(access, session, catalog, resolved->identifier(),
            columns, replace->partitioning(), *spec, replace->or_create(), invalidate)};
    }
    if (const auto create = access.cast<const c::CreateTableAsSelect>(plan)) {
        const auto resolved = access.cast<const c::ResolvedIdentifier>(create->name());
        const auto specification = create->table_spec();
        const auto *spec = std::get_if<c::TableSpec::Ptr>(&specification);
        if (!resolved || !spec || !create->is_analyzed() || !create->resolved()) return {};

        const auto catalog = access.cast<const c::TableCatalog>(resolved->catalog());
        if (!catalog) throw UnsupportedQueryExecutionPath("CREATE TABLE AS SELECT requires a table catalog");
        const auto &location = (*spec)->location();
        if (location && !location->empty() && location->front() == '/')
            throw UnsupportedQueryExecutionPath("CREATE TABLE AS SELECT requires a qualified URI for an absolute location");

        const auto session = active_session();
        if (const auto staging = access.cast<const c::StagingTableCatalog>(resolved->catalog())) {
            return {c::NodeFactory<AtomicCreateTableAsSelectExec>::make(access, session, staging,
                resolved->identifier(), create->partitioning(), create->query(), *spec, create->write_options(),
                create->ignore_if_exists())};
        }
        return {c::NodeFactory<CreateTableAsSelectExec>::make(access, session, catalog, resolved->identifier(),
            create->partitioning(), create->query(), *spec, create->write_options(), create->ignore_if_exists())};
    }
    if (const auto replace = access.cast<const c::ReplaceTableAsSelect>(plan)) {
        const auto resolved = access.cast<const c::ResolvedIdentifier>(replace->name());
        const auto specification = replace->table_spec();
        const auto *spec = std::get_if<c::TableSpec::Ptr>(&specification);
        if (!resolved || !spec || !replace->is_analyzed() || !replace->resolved()) return {};

        const auto catalog = access.cast<const c::TableCatalog>(resolved->catalog());
        if (!catalog) throw UnsupportedQueryExecutionPath("REPLACE TABLE AS SELECT requires a table catalog");
        const auto &location = (*spec)->location();
        if (location && !location->empty() && location->front() == '/')
            throw UnsupportedQueryExecutionPath("REPLACE TABLE AS SELECT requires a qualified URI for an absolute location");

        const auto session = active_session();
        const auto invalidate = c::NodeFactory<InvalidateReplacedTable>::make(access, session);
        if (const auto staging = access.cast<const c::StagingTableCatalog>(resolved->catalog())) {
            return {c::NodeFactory<AtomicReplaceTableAsSelectExec>::make(access, session, staging,
                resolved->identifier(), replace->partitioning(), replace->query(), *spec, replace->write_options(),
                replace->or_create(), invalidate)};
        }
        return {c::NodeFactory<ReplaceTableAsSelectExec>::make(access, session, catalog, resolved->identifier(),
            replace->partitioning(), replace->query(), *spec, replace->write_options(), replace->or_create(), invalidate)};
    }
    if (const auto drop = access.cast<const c::DropTable>(plan)) {
        const auto resolved = access.cast<const c::ResolvedIdentifier>(drop->child());
        if (!resolved) return {};
        const auto catalog = access.cast<const c::TableCatalog>(resolved->catalog());
        if (!catalog) throw UnsupportedQueryExecutionPath("DROP TABLE requires a table catalog");
        const auto session = active_session();
        const auto invalidate = c::NodeFactory<UncacheDroppedTable>::make(access, session, *resolved);
        return {c::NodeFactory<DropTableExec>::make(access, session, catalog, resolved->identifier(),
            drop->if_exists(), drop->purge(), invalidate)};
    }
    if (const auto refresh = access.cast<const c::RefreshTable>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(refresh->child());
        if (!resolved) return {};
        const auto session = active_session();
        const auto recache = c::NodeFactory<RecacheResolvedTable>::make(access, session, resolved);
        return {c::NodeFactory<RefreshTableExec>::make(access, session, resolved->catalog(),
            resolved->identifier(), recache)};
    }
    if (const auto rename = access.cast<const c::RenameTable>(plan)) {
        const auto resolved = access.cast<const c::ResolvedTable>(rename->child());
        if (!resolved) return {};
        if (rename->is_view())
            throw UnsupportedQueryExecutionPath("ALTER VIEW cannot rename a resolved table");
        const auto &name = rename->new_name();
        if (name.empty()) throw std::invalid_argument("RENAME TABLE requires a target name");
        const auto target = c::Identifier::of(std::vector<std::string>(name.begin(), name.end() - 1), name.back());
        const auto session = active_session();
        const auto invalidate = c::NodeFactory<UncacheRenamedTable>::make(access, session, resolved);
        const auto recache = c::NodeFactory<CacheRenamedTable>::make(access);
        return {c::NodeFactory<RenameTableExec>::make(access, session, resolved->catalog(),
            resolved->identifier(), target, invalidate, recache)};
    }
    if (const auto cache = access.cast<const c::CacheTable>(plan))
        return {c::NodeFactory<CacheTableExec>::make(access, active_session(), cache->table(),
            cache->multipart_identifier(), cache->is_lazy(), cache->options())};
    if (const auto cache = access.cast<const c::CacheTableAsSelect>(plan))
        return {c::NodeFactory<CacheTableAsSelectExec>::make(access, active_session(), cache->temp_view_name(),
            cache->plan(), cache->original_text(), cache->is_lazy(), cache->options(), cache->referred_temp_functions())};
    if (const auto uncache = access.cast<const c::UncacheTable>(plan)) {
        bool temporary_view = false;
        if (const auto alias = access.cast<const c::SubqueryAlias>(uncache->table()))
            if (const auto view = access.cast<const c::View>(alias->child())) temporary_view = view->is_temp_view();
        return {c::NodeFactory<UncacheTableExec>::make(access, active_session(), uncache->table(), !temporary_view)};
    }
    const auto operation = this->operation()->unapply(plan);
    if (!operation) return {};
    const auto relation = c::CurrentAccess::get().cast<const c::DataSourceV2ScanRelation>(operation->child);
    if (!relation) return {};
    SparkPlan::Expressions runtime_filters;
    SparkPlan::Expressions residual_filters;
    for (const auto &filter : operation->filters) {
        if (access.cast<const c::DynamicPruningSubquery>(filter) ||
            access.cast<const c::DynamicPruningExpression>(filter)) {
            runtime_filters.push_back(filter);
        } else {
            if (filter->tree_pattern_bits().contains_pattern(c::TreePattern::DYNAMIC_PRUNING_EXPRESSION) ||
                filter->tree_pattern_bits().contains_pattern(c::TreePattern::DYNAMIC_PRUNING_SUBQUERY))
                throw c::UnsupportedScanPath("DataSourceV2Strategy runtime filtering requires a top-level predicate");
            residual_filters.push_back(filter);
        }
    }
    auto scan = c::NodeFactory<BatchScanExec>::make(access, relation->output(), relation->scan(),
        std::move(runtime_filters), relation->ordering(), relation->relation()->table(), relation->key_grouped_partitioning());
    SparkPlan::Ptr result = scan;
    if (!residual_filters.empty()) {
        auto condition = residual_filters.front();
        for (size_t i = 1; i < residual_filters.size(); ++i)
            condition = c::NodeFactory<c::And>::make(access, std::move(condition), residual_filters[i]);
        result = c::NodeFactory<FilterExec>::make(access, std::move(condition), result);
    }
    const auto output = result->output();
    bool same = output.size() == operation->projects.size();
    for (size_t i = 0; same && i < output.size(); ++i)
        same = output[i]->fast_equals(*operation->projects[i]);
    // The source non-columnar branch retains Project for its representation
    // boundary. Here it is a normal native projection, never a row converter.
    if (!same || !scan->supports_columnar()) result = c::NodeFactory<ProjectExec>::make(access, operation->projects, result);
    return {result};
}
} // namespace lemo::execution::datasources::v2
