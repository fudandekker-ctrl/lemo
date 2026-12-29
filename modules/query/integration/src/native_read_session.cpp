#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "native_result_recipe.hpp"
#include "lemo/rdd/thread_context.hpp"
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
#include "lemo/cli/native_read_session.hpp"
#include "merge_count_branches.hpp"
#include "merge_cte_aggregates.hpp"
#include "lemo/execution/cache_manager.hpp"
#include "lemo/cli/native_command_string_result.hpp"
#include "native_read_planner_backend.hpp"
#include "lemo/cli/native_scalar_subquery_runtime.hpp"
#include "lemo/cli/native_in_subquery_runtime.hpp"
#include "lemo/cli/native_metadata_only_query_host.hpp"
#include "lemo/native_planning/catalyst_analyzer_settings.hpp"
#include "lemo/native_planning/catalyst_optimizer_settings.hpp"
#include "lemo/native_planning/catalyst_optimizer_read.hpp"
#include "lemo/native_planning/catalyst_math.hpp"
#include "lemo/native_planning/catalyst_set_operations.hpp"
#include "lemo/execution/spark_optimizer.hpp"
#include "lemo/execution/adaptive/adaptive_rules_holder.hpp"
#include "lemo/execution/adaptive/adaptive_execution_context.hpp"
#include "lemo/execution/adaptive/aqe_optimizer.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "lemo/catalyst/plans/logical/v2_show_commands.hpp"
#include "lemo/execution/datasources/v2/show_functions_exec.hpp"
#include "lemo/catalyst/analysis/analyzer_resolution_services.hpp"
#include "lemo/catalyst/analysis/unresolved_catalog_relations.hpp"
#include "lemo/execution/spark_planner_backend.hpp"
#include "lemo/execution/command/resolve_view_commands.hpp"
#include "lemo/execution/command/resolve_describe_function.hpp"
#include "lemo/execution/command/executed_command_exec.hpp"
#include "lemo/execution/command/catalog_control_descriptions.hpp"
#include "lemo/execution/command/database_descriptions.hpp"
#include "lemo/execution/command_result.hpp"
#include "lemo/execution/columnar/in_memory_relation.hpp"
#include "lemo/catalyst/optimizer/eliminate_resolved_hint.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/catalyst/plans/logical/data_source_relation.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "lemo/catalyst/expressions/aggregate/native_aggregate.hpp"
#include "lemo/catalyst/expressions/decimal_expressions.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <algorithm>
#include <thread>
namespace lemo {
namespace {
namespace c = catalyst;
namespace e = execution;
using SessionPtr = NativeReadSession::Ptr;
class NativeReadCacheHost final : public e::CacheManagerHost {
    struct GCArgs { cppgc::Member<const c::HintErrorHandler> hints; };
    friend struct c::NodeFactory<NativeReadCacheHost>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::PlanningBorrow<const c::HintErrorHandler> hints) {
        return {access.member(hints)};
    }
public:
    NativeReadCacheHost(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : CacheManagerHost(access), hints_(args.hints) {}

    e::PlanningBorrow<const c::EliminateResolvedHint> hint_extractor() const override {
        auto access = e::CurrentAccess::get();
        return c::NodeFactory<c::EliminateResolvedHint>::make(access, access.local(hints_));
    }

    bool same_cache_result(LogicalPtr left, LogicalPtr right) const override {
        if (left->same_result(*right)) return true;
        auto access = e::CurrentAccess::get();
        struct Source {
            c::Table::Ptr table;
            e::PlanningBorrow<const NativeFixedInput> input;
        };
        std::vector<Source> representatives;
        const auto canonicalize = [&](LogicalPtr plan) {
            return plan->transform_down_with_subqueries([&](const LogicalPtr &node) -> std::optional<LogicalPtr> {
                const auto relation = access.cast<const c::DataSourceRelation>(node);
                if (!relation) return {};
                const auto table = access.cast<const NativeQueryTable>(relation->table());
                if (!table || typeid(*table) != typeid(NativeQueryTable)) return {};
                const auto input = native_fixed_read_input(*table, relation->options());
                if (!input || !input->definition().snapshot ||
                    input->definition().snapshot->catalog_revision <= 0) return {};
                const auto &value = input->definition();
                const auto &snapshot = *value.snapshot;
                const auto found = std::find_if(representatives.begin(), representatives.end(), [&](const auto &entry) {
                    const auto &candidate = entry.input->definition();
                    const auto &version = *candidate.snapshot;
                    return entry.input->table_name() == input->table_name() &&
                        version.table_id == snapshot.table_id && version.catalog_revision == snapshot.catalog_revision &&
                        version.metadata_uri == snapshot.metadata_uri && version.snapshot_id == snapshot.snapshot_id &&
                        candidate.files == value.files && candidate.object_uris == value.object_uris &&
                        candidate.empty_source == value.empty_source && candidate.schema == value.schema &&
                        candidate.parquet_read_schema == value.parquet_read_schema;
                });
                if (found == representatives.end()) {
                    representatives.push_back({table,input});
                    return {};
                }
                if (found->table == table) return {};
                // This copy is only compared by same_result. Execution keeps
                // the current plan and its query-owned source and split policy.
                return c::NodeFactory<c::DataSourceRelation>::make(access, found->table, relation->output(),
                    relation->catalog(), relation->identifier(), c::CaseInsensitiveStringMap(relation->options()));
            });
        };
        const auto lhs = canonicalize(left);
        const auto rhs = canonicalize(right);
        return lhs->same_result(*rhs);
    }

    void Trace(cppgc::Visitor *visitor) const override { CacheManagerHost::Trace(visitor); visitor->Trace(hints_); }

    e::QueryExecutionSession::Ptr session_for_cache(e::QueryExecutionSession::Ptr session,
            const std::vector<std::string> &keys) const override {
        const auto native = e::CurrentAccess::get().cast<const NativeReadSession>(session);
        if (!native || native->cache_manager_host() != local_self<NativeReadCacheHost>())
            throw e::UnsupportedQueryExecutionPath("cache plan requires its native shared Session");
        return native->cache_session_with_configs_off(keys);
    }
private:
    cppgc::Member<const c::HintErrorHandler> hints_;
};
// Only synchronous owner scopes borrow this pointer. No managed view is stored
// in an inheritable ThreadContext/DynamicVariable or carried to a Task thread.
const NativeReadSession *&active_binding() {
    static thread_local const NativeReadSession *active = nullptr;
    return active;
}
template<class T> execution::PlanningBorrow<const T> required(execution::PlanningBorrow<const T> owner, const char *name) {
    if (!owner) throw std::invalid_argument(std::string("NativeReadSession requires ") + name);
    return owner;
}
NativeReadCachePolicy require_policy(NativeReadCachePolicy policy) {
    if (policy != NativeReadCachePolicy::DisabledRegistration && policy != NativeReadCachePolicy::SharedRegistry)
        throw e::UnsupportedQueryExecutionPath("native read cache registration/reuse policy is unsupported");
    return policy;
}
NativeReadSessionOptions require_options(NativeReadSessionOptions options) {
    for (const auto &rule : options.normalization_rules)
        if (!rule) throw std::invalid_argument("NativeReadSession normalization rule is null");
    for (const auto *rules : {&options.resolution_rules, &options.hint_resolution_rules, &options.post_hoc_resolution_rules})
        for (const auto &rule : *rules)
            if (!rule) throw std::invalid_argument("NativeReadSession Analyzer extension rule is null");
    for (const auto &check : options.extended_check_rules)
        if (!bool(check.state())) throw std::invalid_argument("NativeReadSession Analyzer extension check is empty");
    if (options.warning && !bool(options.warning->state()))
        throw std::invalid_argument("NativeReadSession graph-warning callback is empty");
    return options;
}
class ReadAnalyzer final : public c::Analyzer {
private:
    friend struct c::NodeFactory<ReadAnalyzer>;
    using StoredRules = NativeReadSessionOptions::StoredRules;
    using StoredChecks = NativeReadSessionOptions::StoredChecks;
    struct GCArgs {
        c::Analyzer::BaseGCArgs base;
        std::tuple<StoredRules, StoredRules, StoredRules, StoredChecks> extensions;
    };
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::PlanningBorrow<const c::CatalogManager> catalog,
            c::AnalyzerSettings settings, const NativeReadSessionOptions &options) {
        auto resolution_rules = options.resolution_rules;
        if (options.view_host)
            resolution_rules.push_back(c::NodeFactory<e::command::ResolveViewCommands>::make(access));
        if (options.catalog_commands)
            resolution_rules.push_back(c::NodeFactory<e::command::ResolveDescribeFunction>::make(access));
        return {c::Analyzer::prepare_base(access, catalog, std::move(settings)), {
            c::FieldCodec<NativeReadSessionOptions::LogicalRules>::store(access, resolution_rules),
            c::FieldCodec<NativeReadSessionOptions::LogicalRules>::store(access, options.hint_resolution_rules),
            c::FieldCodec<NativeReadSessionOptions::LogicalRules>::store(access, options.post_hoc_resolution_rules),
            c::FieldCodec<NativeReadSessionOptions::ExtendedChecks>::store(access, options.extended_check_rules)}};
    }
public:
    ReadAnalyzer(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : c::Analyzer(access, std::move(args.base)), extensions_(std::move(args.extensions)) {}
    void Trace(cppgc::Visitor *visitor) const override {
        c::Analyzer::Trace(visitor); extensions_.Trace(visitor);
    }
    NativeReadSessionOptions::LogicalRules extended_resolution_rules() const override {
        auto access = e::CurrentAccess::get(); return c::FieldRead<StoredRules>::read(access, extensions_.get<0>());
    }
    NativeReadSessionOptions::LogicalRules hint_resolution_rules() const override {
        auto access = e::CurrentAccess::get(); return c::FieldRead<StoredRules>::read(access, extensions_.get<1>());
    }
    NativeReadSessionOptions::LogicalRules post_hoc_resolution_rules() const override {
        auto access = e::CurrentAccess::get(); return c::FieldRead<StoredRules>::read(access, extensions_.get<2>());
    }
    NativeReadSessionOptions::ExtendedChecks extended_check_rules() const override {
        auto access = e::CurrentAccess::get(); return c::FieldRead<StoredChecks>::read(access, extensions_.get<3>());
    }
private:
    c::PlanningFields<StoredRules, StoredRules, StoredRules, StoredChecks> extensions_;
protected:
    bool is_view(const std::vector<std::string> &) const override {
        throw c::UnsupportedAnalysisPath("native bound read does not provide View catalog lookup");
    }
};
bool catalog_control_command(const c::LogicalPlan::Ptr &plan) {
    auto access = e::CurrentAccess::get();
    if (const auto drop = access.cast<const e::command::DropFunctionCommand>(plan)) return drop->is_temp();
    return access.cast<const e::command::SetCatalogCommand>(plan) ||
        access.cast<const e::command::SetNamespaceCommand>(plan) ||
        access.cast<const e::command::ShowCatalogsCommand>(plan) ||
        access.cast<const e::command::ShowCurrentNamespaceCommand>(plan) ||
        access.cast<const e::command::DescribeFunctionCommand>(plan);
}

bool session_control_command(const c::LogicalPlan::Ptr &plan, bool catalog_commands, bool refresh_resource) {
    return (catalog_commands && catalog_control_command(plan)) ||
        (refresh_resource && e::CurrentAccess::get().cast<const e::datasources::RefreshResource>(plan));
}

bool show_functions_namespace(const c::LogicalPlan::Ptr &plan, e::PlanningBorrow<const c::CatalogManager> manager,
        bool allow_unresolved) {
    auto access = e::CurrentAccess::get();
    const auto show = access.cast<const c::ShowFunctions>(plan);
    if (!show) return false;
    const auto target = show->namespace_plan();
    if (const auto resolved = access.cast<const c::ResolvedNamespace>(target)) {
        const auto plugin = resolved->catalog();
        return access.cast<const c::FunctionCatalog>(plugin) && manager->catalog(plugin->name()) == plugin;
    }
    if (!allow_unresolved) return false;
    if (access.cast<const c::CurrentNamespace>(target)) return true;
    const auto ns = access.cast<const c::UnresolvedNamespace>(target);
    return ns && !ns->fetch_metadata();
}

bool describe_function_identifier(const c::LogicalPlan::Ptr &plan) {
    auto access = e::CurrentAccess::get();
    const auto describe = access.cast<const c::DescribeFunction>(plan);
    if (!describe) return false;
    const auto target = describe->child();
    return access.cast<const c::UnresolvedFunctionName>(target) ||
        access.cast<const c::ResolvedNonPersistentFunc>(target) ||
        access.cast<const c::ResolvedPersistentFunc>(target);
}

bool session_control_plan(const c::LogicalPlan::Ptr &plan, e::QueryExecutionSession::Ptr session,
        bool catalog_commands, bool refresh_resource) {
    if (!catalog_commands && !refresh_resource) return false;
    auto access = e::CurrentAccess::get();
    if (const auto result = access.cast<const c::CommandResult>(plan)) {
        const auto command = result->command_logical_plan();
        if (catalog_commands && show_functions_namespace(command, session->analyzer()->catalog_manager(), false)) {
            const auto show = access.cast<const c::ShowFunctions>(command);
            const auto ns = access.cast<const c::ResolvedNamespace>(show->namespace_plan());
            const auto physical = access.cast<const e::datasources::v2::ShowFunctionsExec>(result->command_physical_plan());
            return physical && physical->session() == session && physical->has_completed_result(result->rows()) &&
                physical->catalog() == access.cast<const c::FunctionCatalog>(ns->catalog()) &&
                physical->name_space() == ns->name_space() && physical->pattern() == show->pattern() &&
                physical->user_scope() == show->user_scope() && physical->system_scope() == show->system_scope() &&
                physical->output() == show->output() && result->output() == show->output();
        }
        const auto physical = access.cast<const e::command::ExecutedCommandExec>(result->command_physical_plan());
        return session_control_command(command, catalog_commands, refresh_resource) && physical && physical->session() == session &&
            physical->cmd()->fast_equals(*command) && result->output() == command->output() &&
            physical->has_completed_result(result->rows());
    }
    return session_control_command(plan, catalog_commands, refresh_resource) ||
        (catalog_commands && show_functions_namespace(plan, session->analyzer()->catalog_manager(), false));
}

bool valid_view_name(const c::TableIdentifier &name) {
    return !name.table.empty() && (!name.database || !name.database->empty()) &&
        (!name.catalog || duckdb::Identifier(*name.catalog) ==
            duckdb::Identifier(std::string(c::CatalogManager::SESSION_CATALOG_NAME)));
}

c::LogicalPlan::Ptr view_command_definition(const c::LogicalPlan::Ptr &plan,
        e::QueryExecutionSession::Ptr session) {
    if (!session || !session->view_command_host()) return {};
    auto access = e::CurrentAccess::get();
    auto command = plan;
    if (const auto result = access.cast<const c::CommandResult>(plan)) {
        command = result->command_logical_plan();
        const auto physical = access.cast<const e::command::ExecutedCommandExec>(result->command_physical_plan());
        if (!physical || physical->session() != session || !physical->cmd()->fast_equals(*command) ||
            !result->output().empty() || result->rows()->row_count() != 0 ||
            !physical->has_completed_result(result->rows()))
            return {};
    }

    if (const auto create = access.cast<const e::command::CreateViewCommand>(command)) {
        const auto name = create->name();
        if (create->is_analyzed() && valid_view_name(name) &&
            (create->view_type() == c::ViewType::PersistedView) == name.catalog.has_value())
            return create->plan();
    } else if (const auto alter = access.cast<const e::command::AlterViewAsCommand>(command)) {
        if (alter->is_analyzed() && valid_view_name(alter->name())) return alter->query();
    }
    return {};
}

c::AnalyzerSettings analyzer_settings(NativeReadConnectionAttachment connection,
        e::PlanningBorrow<const c::CatalogManager> catalog, e::PlanningBorrow<const c::HintErrorHandler> hints,
        NativeReadSQLConfAttachment conf, bool view_commands, bool catalog_commands, bool refresh_resource,
        NativeReadSessionOptions::ViewLookup view_lookup) {
    const auto sensitive = conf.get()->case_sensitive_analysis();
    auto access = e::CurrentAccess::get();
    auto names = c::PlanningClosure<bool(const std::string &, const std::string &)>::make(access, std::tuple<bool>{sensitive},
        [](e::PlanningOwnerAccess &, const std::tuple<bool> &state, const std::string &left, const std::string &right) {
            return std::get<0>(state) ? left == right : duckdb::Identifier(left) == duckdb::Identifier(right);
        });
    auto settings = make_native_read_analyzer_settings(access, std::move(connection), catalog, hints, std::move(conf), std::move(names), {}, std::move(view_lookup), catalog_commands);
    if (!view_commands && !catalog_commands && !refresh_resource) return settings;

    auto services = settings.resolution_services->values();
    using Validator = decltype(services.validate_read_plan);
    using Captures = std::tuple<Validator, bool, bool, bool, e::PlanningBorrow<const c::CatalogManager>>;
    services.validate_read_plan = Validator::make(access,
        Captures{services.validate_read_plan, view_commands, catalog_commands, refresh_resource, catalog},
        [](e::PlanningOwnerAccess &owner, const Captures &captured, const c::LogicalPlan::Ptr &plan) {
            const auto &validate = std::get<0>(captured);
            if (session_control_command(plan, std::get<2>(captured), std::get<3>(captured))) return;
            if (std::get<2>(captured)) {
                if (owner.cast<const c::ShowFunctions>(plan)) {
                    if (show_functions_namespace(plan, std::get<4>(captured), true)) return;
                    throw c::UnsupportedAnalysisPath("SHOW FUNCTIONS requires a namespace in a session function catalog");
                }
                if (owner.cast<const c::DescribeFunction>(plan)) {
                    if (describe_function_identifier(plan)) return;
                    throw c::UnsupportedAnalysisPath("DESCRIBE FUNCTION requires a function identifier");
                }
            }
            if (!std::get<1>(captured)) { validate(plan); return; }
            if (const auto create = owner.cast<const c::CreateView>(plan)) {
                if (!owner.cast<const c::UnresolvedIdentifier>(create->child()) &&
                    !owner.cast<const c::ResolvedIdentifier>(create->child()))
                    throw c::UnsupportedAnalysisPath("CREATE VIEW requires a catalog identifier");
                validate(create->query());
            } else if (const auto alter = owner.cast<const c::AlterViewAs>(plan)) {
                if (!owner.cast<const c::UnresolvedView>(alter->child()) &&
                    !owner.cast<const c::ResolvedPersistentView>(alter->child()) &&
                    !owner.cast<const c::ResolvedTempView>(alter->child()))
                    throw c::UnsupportedAnalysisPath("ALTER VIEW AS requires a view identifier");
                validate(alter->query());
            } else if (const auto command = owner.cast<const e::command::CreateViewCommand>(plan)) {
                const auto name = command->name();
                if (!valid_view_name(name)) throw c::UnsupportedAnalysisPath("invalid view command identifier");
                if ((command->view_type() == c::ViewType::PersistedView) != name.catalog.has_value())
                    throw c::UnsupportedAnalysisPath("CREATE VIEW identity must match its view type");
                validate(command->plan());
            } else if (const auto command = owner.cast<const e::command::AlterViewAsCommand>(plan)) {
                if (!valid_view_name(command->name())) throw c::UnsupportedAnalysisPath("invalid view command identifier");
                validate(command->query());
            } else {
                validate(plan);
            }
        });
    {
        using MetadataCommand = c::ApplyDefaultCollationToStringType::MetadataCommand;
        using CommandOptions = std::tuple<bool, bool, bool>;
        auto command = MetadataCommand::make(access, CommandOptions{catalog_commands, refresh_resource, view_commands},
            [](e::PlanningOwnerAccess &owner, const CommandOptions &options,
                    const c::LogicalPlan::Ptr &plan) -> std::optional<c::LogicalPlan::Ptr> {
                const auto [catalog, refresh, views] = options;
                if (session_control_command(plan, catalog, refresh) ||
                        (catalog && (describe_function_identifier(plan) || owner.cast<const c::ShowFunctions>(plan))))
                    return c::LogicalPlan::Ptr{};
                if (!views) return std::nullopt;
                if (const auto create = owner.cast<const c::CreateView>(plan); create && !create->collation())
                    return create->query();
                if (const auto create = owner.cast<const e::command::CreateViewCommand>(plan); create && !create->collation())
                    return create->plan();
                if (const auto alter = owner.cast<const c::AlterViewAs>(plan)) {
                    const auto persistent = owner.cast<const c::ResolvedPersistentView>(alter->child());
                    const auto temporary = owner.cast<const c::ResolvedTempView>(alter->child());
                    if ((!persistent || !persistent->metadata().collation) && (!temporary || !temporary->metadata().collation))
                        return alter->query();
                }
                if (const auto alter = owner.cast<const e::command::AlterViewAsCommand>(plan))
                    return alter->query();
                return std::nullopt;
            });
        services.default_collation = c::NodeFactory<c::ApplyDefaultCollationToStringType>::make(access, std::move(command));
        services.collation = c::NodeFactory<c::CollationRulesRunner>::make(
            access, services.default_collation, services.collation_type_casts);
    }
    settings.resolution_services = c::NodeFactory<c::AnalyzerResolutionServices>::make(access, std::move(services));
    return settings;
}
class SessionActivation final : public e::QueryExecutionSession::ActiveScope {
public:
    SessionActivation(SessionPtr owner, NativeReadSQLConfAttachment conf, std::optional<NativeReadSessionOptions::Warning> warning)
        : owner_(std::move(owner)), previous_(NativeReadSession::active_session()), thread_(std::this_thread::get_id()) {
        active_binding() = &*owner_;
        try {
            conf_scope_ = std::make_unique<sql::internal::SQLConf::ExistingScope>(conf.get());
            if (warning) warning_scope_.emplace(std::move(conf), *warning);
        } catch (...) {
            const auto failure = std::current_exception();
            warning_scope_.reset(); conf_scope_.reset();
            try { active_binding() = previous_ ? &*previous_ : nullptr; } catch (...) { std::terminate(); }
            std::rethrow_exception(failure);
        }
    }
    ~SessionActivation() override {
        if (thread_ != std::this_thread::get_id()) std::terminate();
        // Graph-warning is owner-stack state and must leave before the actual
        // existingConf binding and previous active Session are restored.
        warning_scope_.reset();
        conf_scope_.reset();
        try { active_binding() = previous_ ? &*previous_ : nullptr; } catch (...) { std::terminate(); }
    }
private:
    const SessionPtr owner_;
    SessionPtr previous_;
    const std::thread::id thread_;
    std::unique_ptr<sql::internal::SQLConf::ExistingScope> conf_scope_;
    std::optional<c::PlanningSQLConfWarningScope> warning_scope_;
};
} // namespace
void NativeReadSession::bind_adaptive_subquery_preparation(
        e::adaptive::AdaptiveExecutionContext::Ptr context,
        e::PlanningBorrow<const c::Rule<e::SparkPlan>> rule) const {
    auto access = e::CurrentAccess::get();
    if (!context || context->session() != local_self<NativeReadSession>() || !rule)
        throw e::UnsupportedQueryExecutionPath("native adaptive subquery preparation requires its query Session");
    subquery_context_ = access.member(context);
    subquery_preparation_ = access.member(rule);
}
e::QueryExecution::PhysicalRules NativeReadSession::adaptive_subquery_preparations(
        e::adaptive::AdaptiveExecutionContext::Ptr context) const {
    auto access = e::CurrentAccess::get();
    if (!context || context != access.local(subquery_context_) || !subquery_preparation_)
        throw e::UnsupportedQueryExecutionPath("native adaptive subquery preparation has no matching query Context");
    return {access.local(subquery_preparation_)};
}
void NativeReadSession::Trace(cppgc::Visitor *visitor) const {
    fields_.Trace(visitor); QueryExecutionSession::Trace(visitor);
    visitor->Trace(subquery_context_);
    visitor->Trace(subquery_preparation_);
}
NativeReadSessionOptions::Stored NativeReadSessionOptions::store(e::PlanningOwnerAccess &access) const {
    return {e::SparkPlannerSettings::store(access, planner), e::NativeBatchPreparationOptions::store(access, preparations), c::FieldCodec<e::QueryExecutionSession::LogicalRules>::store(access, normalization_rules),
        c::FieldCodec<std::optional<Warning>>::store(access, warning), access.member(adaptive_rules),
        c::FieldCodec<LogicalRules>::store(access, resolution_rules),
        c::FieldCodec<LogicalRules>::store(access, hint_resolution_rules),
        c::FieldCodec<LogicalRules>::store(access, post_hoc_resolution_rules),
        c::FieldCodec<ExtendedChecks>::store(access, extended_check_rules),
        access.member(scalar_subquery_runtime), access.member(in_subquery_runtime),
        access.member(cache_runtime), access.member(cache_serializer), access.member(cache_host), access.member(cache_command_host),
        access.member(view_host),
        c::FieldCodec<ViewLookup>::store(access, persistent_view_lookup), catalog_commands};
}
NativeReadSessionOptions NativeReadSessionOptions::read(e::PlanningOwnerAccess &access, const Stored &stored) {
    return {e::SparkPlannerSettings::read(access, std::get<0>(stored)),
        e::NativeBatchPreparationOptions::read(access, std::get<1>(stored)),
        c::FieldRead<std::decay_t<decltype(std::get<2>(stored))>>::read(access, std::get<2>(stored)),
        c::FieldRead<std::decay_t<decltype(std::get<3>(stored))>>::read(access, std::get<3>(stored)),
        access.local(std::get<4>(stored)),
        c::FieldRead<StoredRules>::read(access, std::get<5>(stored)),
        c::FieldRead<StoredRules>::read(access, std::get<6>(stored)),
        c::FieldRead<StoredRules>::read(access, std::get<7>(stored)),
        c::FieldRead<StoredChecks>::read(access, std::get<8>(stored)),
        access.local(std::get<9>(stored)), access.local(std::get<10>(stored)),
        access.local(std::get<11>(stored)), access.local(std::get<12>(stored)),
        access.local(std::get<13>(stored)), access.local(std::get<14>(stored)),
        access.local(std::get<15>(stored)),
        c::FieldRead<c::FieldCodec<ViewLookup>::Stored>::read(access, std::get<16>(stored)), std::get<17>(stored)};
}
e::PlanningBorrow<const e::adaptive::AdaptiveRulesHolder> NativeReadSession::adaptive_rules_holder() const {
    auto holder = c::CurrentAccess::get().local(std::get<4>(fields_.get<7>()));
    return holder ? holder : QueryExecutionSession::adaptive_rules_holder();
}
e::adaptive::AQEOptimizerInputs NativeReadSession::adaptive_optimizer_inputs() const {
    auto access = c::CurrentAccess::get();
    // Reuse the Session's original graph; access still checks its native lease.
    (void)connection();
    (void)fields_.get<3>().get().get();
    const auto native = access.local(fields_.get<12>());
    e::adaptive::AQEOptimizerInputs result;
    result.local_relations = native->local_relations();
    result.cast = native->cast_factory();
    result.alias_projection = native->alias_projection();
    result.limits = native->eliminate_limits();
    result.grouping_type_check = c::FieldRead<Grouping>::read(access, fields_.get<13>());
    result.log_sink = c::FieldRead<Log>::read(access, fields_.get<14>());
    // This same typed sentinel already serves the original Optimizer's stats.
    result.default_literals = native->distinct_keys().default_literal;
    return result;
}
NativeReadSession::Ptr NativeReadSession::create(e::PlanningOwnerAccess &access, NativeReadConnectionAttachment connection,
        e::PlanningBorrow<const c::CatalogManager> catalog, e::PlanningBorrow<const c::HintErrorHandler> hints,
        NativeReadSQLConfAttachment conf, e::PlanningBorrow<const sql::ExperimentalMethods> experimental,
        e::PlanningBorrow<const e::SparkPlanRDDBackend> backend, NativeReadAnalysisDiagnostics::Ptr diagnostics,
        NativeReadCachePolicy policy, NativeReadSessionOptions options) {
    return c::NodeFactory<NativeReadSession>::make(access, std::move(connection), catalog, hints, std::move(conf),
        experimental, backend, diagnostics, policy, std::move(options));
}
namespace {
constexpr const char *window_key_rule_name = "lemo.native.PrepareWindowKeys";
class PrepareWindowKeys final : public c::Rule<c::LogicalPlan> {
    friend struct c::NodeFactory<PrepareWindowKeys>;
    struct GCArgs { std::string name; };
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {window_key_rule_name}; }
public:
    PrepareWindowKeys(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &plan) const override { return lower_native_window_keys(plan); }
};
constexpr const char *round_scale_rule_name = "lemo.native.PrepareRoundScales";
class PrepareRoundScales final : public c::Rule<c::LogicalPlan> {
    friend struct c::NodeFactory<PrepareRoundScales>;
    using Fields = c::PlanningFields<c::QualifiedNative<NativeReadConnectionAttachment>>;
    struct GCArgs { std::string name; Fields fields; };
    static GCArgs prepare(e::PlanningOwnerAccess &, NativeReadConnectionAttachment connection) {
        return {round_scale_rule_name, Fields(std::make_tuple(c::qualify_native(std::move(connection))))};
    }
public:
    PrepareRoundScales(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &plan) const override {
        if (!plan) throw std::invalid_argument("native Round scale preparation requires its bound LP");
        if (!plan->tree_pattern_bits().contains_pattern(c::TreePattern::ROUND_BASE)) return plan;
        auto access = c::CurrentAccess::get();
        auto &connection = *fields_.get<0>().get().get();
        // Top-down expression traversal freezes an outer scale before visiting
        // nested Round nodes inside that already-evaluated control expression.
        return plan->transform_all_expressions_with_subqueries(
            [&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
                const auto round = access.cast<const c::RoundBase>(expression);
                if (!round) return {};
                const auto prepared = freeze_native_round_scale(connection, round);
                return prepared == round ? std::nullopt : std::optional<c::Expression::Ptr>{prepared};
            });
    }
private:
    const Fields fields_;
};
constexpr const char *window_frame_rule_name = "lemo.native.PrepareWindowFrameConstants";
class PrepareWindowFrameConstants final : public c::Rule<c::LogicalPlan> {
    friend struct c::NodeFactory<PrepareWindowFrameConstants>;
    using Fields = c::PlanningFields<c::QualifiedNative<NativeReadConnectionAttachment>>;
    struct GCArgs { std::string name; Fields fields; };
    static GCArgs prepare(e::PlanningOwnerAccess &, NativeReadConnectionAttachment connection) {
        return {window_frame_rule_name, Fields(std::make_tuple(c::qualify_native(std::move(connection))))};
    }
public:
    PrepareWindowFrameConstants(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &plan) const override {
        return freeze_native_window_frame_constants(*fields_.get<0>().get().get(),plan);
    }
private:
    const Fields fields_;
};
class ReadOptimizer final : public e::SparkOptimizer {
    friend struct c::NodeFactory<ReadOptimizer>;
    using Fields = c::PlanningFields<c::QualifiedNative<NativeReadConnectionAttachment>, bool>;
    struct GCArgs { GCBase base; Fields fields; };
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::PlanningBorrow<const c::CatalogManager> catalog,
            e::PlanningBorrow<const c::SessionCatalog> session_catalog,
            e::PlanningBorrow<const sql::ExperimentalMethods> experimental, c::OptimizerSettings settings,
            NativeReadConnectionAttachment connection, bool exchange_reuse) {
        return {prepare_optimizer(access, catalog, session_catalog, experimental, std::move(settings)),
            Fields(std::make_tuple(c::qualify_native(std::move(connection)), exchange_reuse))};
    }
public:
    ReadOptimizer(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkOptimizer(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { SparkOptimizer::Trace(visitor); fields_.Trace(visitor); }
    std::vector<Batch> pre_optimization_batches() const override {
        auto access = c::CurrentAccess::get();
        return {{"Native Window frame constants", once,
            {c::NodeFactory<PrepareWindowFrameConstants>::make(access, fields_.get<0>().get())}},
            {"Native Round scales", once,
            {c::NodeFactory<PrepareRoundScales>::make(access, fields_.get<0>().get())}},
            {"Merge native count branches", once, {c::NodeFactory<MergeCountBranches>::make(access)}},
            {"Merge native CTE aggregates", once, {c::NodeFactory<MergeCTEAggregates>::make(access, fields_.get<1>())}}};
    }
    std::vector<Batch> default_batches() const override {
        auto result = SparkOptimizer::default_batches();
        auto access = c::CurrentAccess::get();
        // FoldablePropagation and the optional candidate rules keep their
        // original order. Reinstall required value slots only after all of them.
        result.push_back({"Native Window frame constants", once,
            {c::NodeFactory<PrepareWindowFrameConstants>::make(access, fields_.get<0>().get())}});
        result.push_back({"Native Window keys", once, {c::NodeFactory<PrepareWindowKeys>::make(access)}});
        return result;
    }
    std::vector<std::string> non_excludable_rules() const override {
        auto result = SparkOptimizer::non_excludable_rules();
        result.push_back(window_key_rule_name);
        result.push_back(round_scale_rule_name);
        result.push_back(window_frame_rule_name);
        return result;
    }
private:
    const Fields fields_;
};
}
NativeReadSession::GCArgs NativeReadSession::prepare(e::PlanningOwnerAccess &access, NativeReadConnectionAttachment connection,
        e::PlanningBorrow<const c::CatalogManager> catalog, e::PlanningBorrow<const c::HintErrorHandler> hints,
        NativeReadSQLConfAttachment conf, e::PlanningBorrow<const sql::ExperimentalMethods> experimental,
        e::PlanningBorrow<const e::SparkPlanRDDBackend> backend, NativeReadAnalysisDiagnostics::Ptr diagnostics,
        NativeReadCachePolicy policy, NativeReadSessionOptions options) {
    required(catalog, "CatalogManager"); required(hints, "HintErrorHandler");
    required(experimental, "ExperimentalMethods"); required(backend, "NativeRDD backend"); required(diagnostics, "analysis diagnostics");
    require_policy(policy); require_options(options);
    if (!options.scalar_subquery_runtime)
        options.scalar_subquery_runtime = c::NodeFactory<NativeScalarSubqueryRuntime>::make(access);
    if (!options.in_subquery_runtime)
        options.in_subquery_runtime = c::NodeFactory<NativeInSubqueryRuntime>::make(access, connection);
    const auto cache_host = policy == NativeReadCachePolicy::SharedRegistry
        ? options.cache_host : e::PlanningBorrow<const e::CacheManagerHost>{};
    auto analyzer = c::NodeFactory<ReadAnalyzer>::make(access, catalog,
        analyzer_settings(connection, catalog, hints, conf, bool(options.view_host), options.catalog_commands,
            bool(cache_host), options.persistent_view_lookup), options);
    // Capture once from the actual query configuration. Physical property
    // getters remain usable without a live Session or SQLConfRuntime host.
    // Resolve explicit SQLConf overrides once into the query-owned native
    // profile. Both pre-lowering and runtime physical preparation consume it.
    const auto sql_conf = conf.get();
    auto &preparations = options.preparations;
    if (sql_conf->contains("spark.sql.execution.removeRedundantProjects"))
        preparations.remove_redundant_projects = sql_conf->remove_redundant_projects();
    if (sql_conf->contains("spark.sql.execution.removeRedundantSorts"))
        preparations.remove_redundant_sorts = sql_conf->remove_redundant_sorts();
    if (sql_conf->contains("spark.sql.execution.replaceHashWithSortAgg"))
        preparations.replace_hash_with_sort_aggregate = sql_conf->replace_hash_with_sort_agg();
    if (sql_conf->contains("spark.sql.orderingAwareLimitOffset"))
        preparations.ordering_aware_limit_offset = sql_conf->ordering_aware_limit_offset();
    if (sql_conf->contains("spark.sql.shuffle.partitions") ||
            sql_conf->contains("spark.sql.adaptive.coalescePartitions.initialPartitionNum")) {
        preparations.requirements.num_shuffle_partitions = sql_conf->num_shuffle_partitions();
        preparations.requirements.default_num_shuffle_partitions = sql_conf->default_num_shuffle_partitions();
    }
    if (sql_conf->contains("spark.sql.maxSinglePartitionBytes"))
        preparations.requirements.max_single_partition_bytes = sql_conf->max_single_partition_bytes();
    if (sql_conf->contains("spark.sql.requireAllClusterKeysForCoPartition"))
        preparations.requirements.shuffle_spec.require_all_cluster_keys_for_co_partition = sql_conf->require_all_cluster_keys_for_co_partition();
    options.planner.require_all_cluster_keys = conf.get()->require_all_cluster_keys_for_distribution();
    // Native broadcast lineage authenticates only direct streamed fields.
    // A build-side equivalent is not a route witness for a later aggregate.
    options.planner.join_selection.broadcast_hash_join.output_partitioning_expand_limit = 0;
    auto &join_selection = options.planner.join_selection.join_selection;
    if (conf.get()->contains("spark.sql.autoBroadcastJoinThreshold"))
        join_selection.auto_broadcast_join_threshold = conf.get()->auto_broadcast_join_threshold();
    if (conf.get()->contains("spark.sql.adaptive.autoBroadcastJoinThreshold"))
        join_selection.adaptive_auto_broadcast_join_threshold = conf.get()->adaptive_auto_broadcast_join_threshold();
    auto planner_backend = make_native_read_planner_backend(access, connection, hints, options.planner.require_all_cluster_keys);
    c::LeftSemiAntiPushDownOptions semi_anti_push_down;
    semi_anti_push_down.join_selection = join_selection;
    using PlannerBackendCapture = std::tuple<e::SparkPlannerBackend::Ptr>;
    semi_anti_push_down.hash_key_support = c::JoinSelectionHelper::HashKeySupport::make(access,
        PlannerBackendCapture{planner_backend},
        [](e::PlanningOwnerAccess &, const PlannerBackendCapture &captures, const c::Expression::Ptr &key) {
            return std::get<0>(captures)->hash_key_supported(key);
        });
    NativeReadCacheLeaf cache_leaf;
    if (cache_host && options.cache_runtime) {
        using CacheCapture = std::tuple<e::columnar::CacheRuntime::Ptr>;
        cache_leaf = NativeReadCacheLeaf::make(access, CacheCapture{options.cache_runtime},
            [](e::PlanningOwnerAccess &owner, const CacheCapture &capture, const c::LogicalPlan::Ptr &node) {
                const auto cached = owner.cast<const e::columnar::InMemoryRelation>(node);
                return cached && cached->cache_builder()->runtime() == std::get<0>(capture) &&
                    cached->cache_builder()->uses_disk_fill();
            });
    }
    auto optimizer_settings = make_native_read_optimizer_settings(access, connection, catalog, hints, conf,
        std::move(semi_anti_push_down), std::move(cache_leaf));
    if (options.view_host || options.catalog_commands || cache_host) {
        using Validator = decltype(optimizer_settings.validate_read_plan);
        using Captures = std::tuple<Validator, e::PlanningBorrow<const e::command::ViewCommandHost>,
            e::PlanningBorrow<const c::CatalogManager>, bool, e::PlanningBorrow<const e::CacheManagerHost>>;
        optimizer_settings.validate_read_plan = Validator::make(access,
            Captures{optimizer_settings.validate_read_plan, options.view_host, catalog, options.catalog_commands, cache_host},
            [](e::PlanningOwnerAccess &owner, const Captures &captured,
                    const c::LogicalPlan::Ptr &plan, c::OptimizerReadPhase phase) {
                const auto active = e::QueryExecutionSession::active_session();
                if (const auto native = owner.cast<const NativeReadSession>(active)) {
                    const bool catalog_commands = std::get<3>(captured) && std::get<17>(native->fields_.get<7>()) &&
                        native->analyzer()->catalog_manager() == std::get<2>(captured);
                    const auto &cache_host = std::get<4>(captured);
                    const bool refresh_resource = cache_host && native->cache_manager_host() == cache_host;
                    if (session_control_plan(plan, native, catalog_commands, refresh_resource)) return;
                }
                const auto definition = active && active->view_command_host() == std::get<1>(captured)
                    ? view_command_definition(plan, active) : c::LogicalPlan::Ptr{};
                // The saved definition is analyzed SQL. It is not optimized by
                // this command, so its read proof remains in the input phase.
                std::get<0>(captured)(definition ? definition : plan,
                    definition ? c::OptimizerReadPhase::Before : phase);
            });
    }
    // Join selection and requirements can each be the first reader of a
    // logical node's stats cache. Share the query's CBO mode without
    // replacing planner-specific estimates such as default_size_in_bytes.
    preparations.requirements.statistics = optimizer_settings.services->statistics();
    join_selection.statistics.cbo_enabled = preparations.requirements.statistics.cbo_enabled;
    if (!join_selection.statistics.constant_evaluator)
        join_selection.statistics.constant_evaluator = preparations.requirements.statistics.constant_evaluator;
    // Share existing collaborators, not a second Settings snapshot or result cache.
    const auto optimizer_services = access.member(optimizer_settings.services);
    auto grouping = c::FieldCodec<c::ExprUtils::GroupingTypeCheck>::store(access, optimizer_settings.grouping_type_check);
    auto log = c::FieldCodec<decltype(c::OptimizerSettings::log_sink)>::store(access, optimizer_settings.log_sink);
    auto optimizer = c::NodeFactory<ReadOptimizer>::make(access, catalog, catalog->v1_session_catalog(), experimental,
        std::move(optimizer_settings), connection, preparations.exchange_reuse);
    auto planner = c::NodeFactory<e::SparkPlanner>::make(access, options.planner, planner_backend, experimental);
    auto stored_options = options.store(access);
    return {c::qualify_native(std::move(connection)), access.member(catalog), access.member(hints), c::qualify_native(std::move(conf)),
        access.member(experimental), access.member(diagnostics), policy, std::move(stored_options), access.member(analyzer),
        access.member(optimizer), access.member(planner), access.member(backend), optimizer_services,
        std::move(grouping), std::move(log)};
}
std::string result_binding_environment(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const e::QueryExecutionSession> session) {
    const auto native = access.cast<const NativeReadSession>(session);
    return native ? native->binding_environment() : std::string{};
}
std::string NativeReadSession::binding_environment() const {
    return capture_native_binding_environment(*connection());
}
NativeReadSession::Ptr NativeReadSession::active_session() {
    if (!util::ThreadContext::is_bound() || !active_binding()) return {};
    return active_binding()->local_self<NativeReadSession>();
}
std::unique_ptr<e::QueryExecutionSession::ActiveScope> NativeReadSession::activate() const {
    if (!util::ThreadContext::is_bound())
        throw e::UnsupportedQueryExecutionPath("native read entry must bootstrap its actual ThreadContext");
    auto access = e::CurrentAccess::get();
    return std::make_unique<SessionActivation>(local_self<NativeReadSession>(), fields_.get<3>().get(),
        c::FieldRead<std::decay_t<decltype(std::get<3>(fields_.get<7>()))>>::read(access, std::get<3>(fields_.get<7>())));
}
e::QueryExecution::Ptr NativeReadSession::execute_plan(LogicalPtr logical, c::QueryPlanningTracker::Ptr tracker) const {
    auto active = activate();
    auto access = e::CurrentAccess::get();
    return c::NodeFactory<e::QueryExecution>::make(access, access.cast<const e::QueryExecutionSession>(local_self<NativeReadSession>()),
        lower_native_window_keys(lower_native_grouping_sets(*connection(), freeze_native_window_frame_constants(*connection(), logical))), tracker);
}
e::QueryExecution::Ptr NativeReadSession::execute_plan(LogicalPtr logical, e::CommandExecutionMode mode) const {
    auto active = activate();
    auto access = e::CurrentAccess::get();
    return c::NodeFactory<e::QueryExecution>::make(access,
        access.cast<const e::QueryExecutionSession>(local_self<NativeReadSession>()),
        lower_native_window_keys(lower_native_grouping_sets(*connection(), freeze_native_window_frame_constants(*connection(), logical))), c::QueryPlanningTracker::Ptr{}, mode);
}
e::PlanningBorrow<const c::Analyzer> NativeReadSession::analyzer() const {
    auto access = e::CurrentAccess::get(); return access.local(fields_.get<8>());
}
e::PlanningBorrow<const c::Optimizer> NativeReadSession::optimizer() const {
    auto access = e::CurrentAccess::get(); return access.local(fields_.get<9>());
}
e::PlanningBorrow<const e::SparkPlanner> NativeReadSession::planner() const {
    auto access = e::CurrentAccess::get(); return access.local(fields_.get<10>());
}
std::shared_ptr<const sql::internal::SQLConf> NativeReadSession::sql_conf() const { return fields_.get<3>().get().get(); }
e::PlanningBorrow<const e::MetadataOnlyQueryHost> NativeReadSession::metadata_only_query_host() const {
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<NativeMetadataOnlyQueryHost>::make(access, fields_.get<0>().get());
}
namespace {
bool same_scalar_filter(const c::Expression::Ptr &left, const c::Expression::Ptr &right,
        const c::AttributeMap<c::AttributePtr> &mapping) {
    const auto &lhs = *left, &rhs = *right;
    if (typeid(lhs) != typeid(rhs)) return false;
    auto access = e::CurrentAccess::get();
    if (const auto attribute = access.cast<const c::Attribute>(right)) {
        const auto target = mapping.get(*attribute);
        return target && access.cast<const c::Attribute>(left)->expr_id() == (*target)->expr_id() &&
            left->can_supply_type(*right) && (*target)->can_supply_type(*attribute);
    }
    if (access.cast<const c::Literal>(right)) return right->data_type().IsIntegral() && left->fast_equals(*right);
    if (const auto comparison = access.cast<const c::BinaryComparison>(right)) {
        const auto other = access.cast<const c::BinaryComparison>(left);
        if (!(comparison->native_binding() == other->native_binding()) ||
                !comparison->left()->data_type().IsIntegral()) return false;
    } else if (!access.cast<const c::And>(right) && !access.cast<const c::IsNotNull>(right)) return false;
    const auto a = left->children(), b = right->children();
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i)
        if (!same_scalar_filter(a[i], b[i], mapping)) return false;
    return true;
}

bool mergeable_scalar_result(const c::Expression::Ptr &value) {
    auto access = e::CurrentAccess::get();
    const auto function = [&](const c::Expression::Ptr &expr, const std::string &name) {
        const auto call = access.cast<const c::AggregateExpression>(expr);
        if (!call || call->mode() != c::AggregateMode::Complete || call->is_distinct() || call->filter())
            return e::PlanningBorrow<const c::NativeAggregateFunction>{};
        const auto fn = access.cast<const c::NativeAggregateFunction>(call->aggregate_function());
        return fn && fn->binding_matches_input() && !fn->order_dependent() && fn->definition()->name() == name
            ? fn : e::PlanningBorrow<const c::NativeAggregateFunction>{};
    };
    if (const auto count = function(value, "count_star")) return count->children().empty();
    const auto division = access.cast<const c::Divide>(value);
    if (!division || !division->binding_matches_input() || division->data_type() != duckdb::LogicalType::DOUBLE)
        return false;
    const auto left = access.cast<const c::Cast>(division->left());
    const auto right = access.cast<const c::Cast>(division->right());
    const auto matches_average_cast = [&](const auto &cast) {
        return cast && cast->mode() == c::CastMode::Native && cast->binding_matches_input() &&
            cast->same_annotated_type(*division);
    };
    if (!matches_average_cast(left) || !matches_average_cast(right)) return false;
    const auto decimal = access.cast<const c::MakeDecimal>(left->child());
    const auto count = function(right->child(), "count");
    if (!decimal || !decimal->binding_matches_input() || !count || count->children().size() != 1) return false;
    const auto sum = function(decimal->child(), "sum");
    if (!sum || sum->children().size() != 1) return false;
    const auto unscaled = access.cast<const c::UnscaledValue>(sum->children()[0]);
    return unscaled && unscaled->binding_matches_input() && access.cast<const c::Attribute>(unscaled->child()) &&
        unscaled->child()->same_annotated_type(*count->children()[0]) &&
        unscaled->child()->fast_equals(*count->children()[0]);
}
}
// Spark 4.0.1 MergeScalarSubqueries: map attributes by input position and
// retain a result ordinal per consumer. At this boundary scans have already
// been bound. Only direct projections of one full, unpartitioned-key scan
// may be stripped. Never infer equivalence from a table name or a hash.
std::vector<e::ScalarAggregatePlanner::Group> NativeReadSession::merge_scalar_aggregates(
        const c::LogicalPlan::Children &plans) const {
    auto access = e::CurrentAccess::get();
    using Named = c::NamedExpressionPtr;
    using Scan = e::PlanningBorrow<const c::DataSourceScanRelation>;
    using Filter = e::PlanningBorrow<const c::Filter>;
    struct Bucket {
        e::PlanningBorrow<const NativeFixedInput> input;
        Scan scan;
        Filter filter;
        std::vector<Named> fields;
        std::vector<size_t> positions;
    };
    std::vector<Bucket> buckets;
    for (size_t index = 0; index < plans.size(); ++index) {
        const auto &plan = plans[index];
        const auto top = access.cast<const c::Project>(plan);
        if (!top || !plan->resolved() || plan->is_streaming() || !plan->deterministic() ||
                plan->output().size() != 1 || plan->tree_pattern_bits().contains_pattern(c::TreePattern::PLAN_EXPRESSION)) continue;
        const auto aggregate = access.cast<const c::Aggregate>(top->child());
        const auto alias = access.cast<const c::Alias>(top->project_list()[0]);
        if (!aggregate || aggregate->hint() || !aggregate->grouping_expressions().empty() ||
                aggregate->output().size() != 1 || !alias || !alias->child()->fast_equals(*aggregate->output()[0])) continue;
        const auto result = access.cast<const c::Alias>(aggregate->aggregate_expressions().front());
        if (!result || !mergeable_scalar_result(result->child())) continue;
        const auto project = access.cast<const c::Project>(aggregate->child());
        if (!project) continue;
        const auto filter = access.cast<const c::Filter>(project->child());
        if (!filter || filter->condition()->throwable()) continue;
        const auto scan = access.cast<const c::DataSourceScanRelation>(filter->child());
        if (!scan || scan->key_grouped_partitioning() || scan->ordering()) continue;
        const auto table = access.cast<const NativeQueryTable>(scan->relation()->table());
        if (!table) continue;
        const auto &source = *table;
        if (typeid(source) != typeid(NativeQueryTable)) continue;
        const auto input = validate_native_fixed_scan(*scan->scan(), table->relation());
        const auto columns = scan->output();
        if (columns.size() != input->definition().schema.size()) continue;
        const auto projected = project->project_list();
        if (!std::all_of(projected.begin(), projected.end(), [&](const auto &item) {
            return std::any_of(columns.begin(), columns.end(), [&](const auto &column) {
                return column->fast_equals(*item);
            });
        })) continue;

        Bucket fresh{input, scan, filter, {}, {}};
        const size_t end = buckets.size();
        // Only adjacent consumers of the same operator may share work.
        // Never revisit a bucket appended while processing this input.
        const bool adjacent = end && buckets.back().positions.back() + 1 == index;
        for (size_t k = adjacent ? end - 1 : end; k <= end; ++k) {
            auto &bucket = k == end ? fresh : buckets[k];
            if (&*bucket.input != &*input || bucket.fields.size() >= 16) continue;
            const auto target = bucket.scan->output();
            if (columns.size() != target.size()) continue;
            c::AttributeMap<c::AttributePtr>::Entries entries;
            for (size_t i = 0; i < columns.size(); ++i)
                entries.emplace_back(columns[i], target[i]);
            const c::AttributeMap<c::AttributePtr> mapping(std::move(entries));
            if (!same_scalar_filter(bucket.filter->condition(), filter->condition(), mapping)) continue;
            bool mapped = true;
            const auto value = result->child()->transform([&](const c::Expression::Ptr &node)
                    -> std::optional<c::Expression::Ptr> {
                if (const auto attribute = access.cast<const c::Attribute>(node)) {
                    const auto replacement = mapping.get(*attribute);
                    if (!replacement || !(*replacement)->can_supply_type(*attribute))
                        mapped = false;
                    else return *replacement;
                }
                return {};
            });
            if (!mapped || !value->resolved()) break;
            const auto output = top->output().front();
            const auto field = c::NodeFactory<c::Alias>::make(access, value, output->name(), output->expr_id(),
                output->qualifier(), alias->explicit_metadata(), alias->non_inheritable_metadata_keys());
            if (!field->to_attribute()->fast_equals(*output)) break;
            if (std::any_of(bucket.fields.begin(), bucket.fields.end(), [&](const Named &prior) {
                return prior->expr_id() == output->expr_id() || access.cast<const c::Alias>(prior)->child()->semantic_equals(*value);
            })) break;
            bucket.fields.push_back(field);
            bucket.positions.push_back(index);
            if (k == end) buckets.push_back(std::move(fresh));
            break;
        }
    }
    std::vector<Group> groups;
    for (const auto &bucket : buckets) {
        if (bucket.fields.size() < 2) continue;
        const auto combined = c::NodeFactory<c::Aggregate>::make(access, c::LogicalPlan::Expressions{},
            bucket.fields, bucket.filter);
        if (!combined->resolved()) continue;
        validate_native_optimizer_read_plan(*connection(), combined, c::OptimizerReadPhase::After);
        groups.push_back({combined, bucket.positions});
    }
    return groups;
}

e::PlanningBorrow<const e::ScalarSubqueryRuntime> NativeReadSession::scalar_subquery_runtime() const {
    auto access = e::CurrentAccess::get(); return access.local(std::get<9>(fields_.get<7>()));
}
e::PlanningBorrow<const e::InSubqueryRuntime> NativeReadSession::in_subquery_runtime() const {
    auto access = e::CurrentAccess::get(); return access.local(std::get<10>(fields_.get<7>()));
}
NativeReadSessionOptions NativeReadSession::options() const {
    auto access = e::CurrentAccess::get(); return NativeReadSessionOptions::read(access, fields_.get<7>());
}
NativeReadSession::Ptr NativeReadSession::cache_session_with_configs_off(const std::vector<std::string> &keys) const {
    auto access = e::CurrentAccess::get();
    if (fields_.get<6>() != NativeReadCachePolicy::SharedRegistry || !cache_runtime())
        throw e::UnsupportedQueryExecutionPath("cache Session clone requires a shared runtime");
    auto conf = sql_conf()->clone();
    for (const auto &key : keys) {
        if (key != "spark.sql.sources.bucketing.autoBucketedScan.enabled" &&
            key != "spark.sql.adaptive.applyFinalStageShuffleOptimizations")
            throw std::invalid_argument("cache Session configuration override is outside the cache contract");
        conf->set_conf_string(key,"false");
    }
    return create(access, fields_.get<0>().get(), access.local(fields_.get<1>()), access.local(fields_.get<2>()),
        NativeReadSQLConfAttachment::acquire(conf), access.local(fields_.get<4>()), native_rdd_backend(),
        access.local(fields_.get<5>()), fields_.get<6>(), options());
}

e::CacheManagerHost::Ptr make_native_read_cache_host(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const c::HintErrorHandler> hints) {
    return access.host_service<NativeReadCacheHost>("native-read-cache-host", [&](e::PlanningOwnerAccess &owner) {
        return c::NodeFactory<NativeReadCacheHost>::make(owner,hints);
    });
}
std::optional<e::NativeBatchPreparationOptions> NativeReadSession::native_batch_preparation_options() const {
    auto access = e::CurrentAccess::get(); return e::NativeBatchPreparationOptions::read(access, std::get<1>(fields_.get<7>()));
}
e::PlanningBorrow<const e::SparkPlanRDDBackend> NativeReadSession::native_rdd_backend() const {
    auto access = e::CurrentAccess::get(); return access.local(fields_.get<11>());
}
NativeReadSession::LogicalRules NativeReadSession::plan_normalization_rules() const {
    auto access = e::CurrentAccess::get();
    return c::FieldRead<std::decay_t<decltype(std::get<2>(fields_.get<7>()))>>::read(access, std::get<2>(fields_.get<7>()));
}
void NativeReadSession::check_for_batch(LogicalPtr plan) const {
    if (!plan) throw std::invalid_argument("null native read batch input");
    plan->foreach_up([](const LogicalPtr &node) {
        if (node->is_streaming()) throw e::UnsupportedQueryExecutionPath("streaming sources require streaming execution");
    });
    const auto self = local_self<NativeReadSession>();
    if (session_control_plan(plan, self, std::get<17>(fields_.get<7>()), bool(cache_manager_host()))) return;
    const auto definition = view_command_definition(plan, self);
    validate_native_optimizer_read_plan(*connection(), definition ? definition : plan, c::OptimizerReadPhase::Before);
}
c::StatisticsOptions NativeReadSession::cache_statistics_options() const {
    auto access = e::CurrentAccess::get();
    (void)connection();
    const auto conf = fields_.get<3>().get().get();
    const auto native = access.local(fields_.get<12>());
    auto statistics = native->statistics();
    // Preserve the old call-boundary snapshot, rather than freezing CBO at Session creation.
    statistics.cbo_enabled = conf->cbo_enabled();
    return statistics;
}
e::PlanningBorrow<const e::columnar::CacheRuntime> NativeReadSession::cache_runtime() const {
    return e::CurrentAccess::get().local(std::get<11>(fields_.get<7>()));
}
e::PlanningBorrow<const e::columnar::CachedBatchSerializer> NativeReadSession::cached_batch_serializer() const {
    const auto supplied = e::CurrentAccess::get().local(std::get<12>(fields_.get<7>()));
    return supplied ? supplied : QueryExecutionSession::cached_batch_serializer();
}
e::PlanningBorrow<const e::CacheManagerHost> NativeReadSession::cache_manager_host() const {
    if (fields_.get<6>() == NativeReadCachePolicy::DisabledRegistration) return {};
    return e::CurrentAccess::get().local(std::get<13>(fields_.get<7>()));
}
e::PlanningBorrow<const e::datasources::v2::CacheTableCommandHost> NativeReadSession::cache_table_command_host() const {
    if (fields_.get<6>() == NativeReadCachePolicy::DisabledRegistration) return {};
    return e::CurrentAccess::get().local(std::get<14>(fields_.get<7>()));
}
e::PlanningBorrow<const e::command::ViewCommandHost> NativeReadSession::view_command_host() const {
    return e::CurrentAccess::get().local(std::get<15>(fields_.get<7>()));
}
e::PlanningBorrow<const e::command::CommandStringResultRuntime> NativeReadSession::command_string_result_runtime() const {
    auto access = e::CurrentAccess::get();
    return c::NodeFactory<NativeCommandStringResultRuntime>::make(access, fields_.get<0>().get());
}
NativeReadSession::LogicalPtr NativeReadSession::use_cached_data(LogicalPtr normalized) const {
    (void)require_policy(fields_.get<6>());
    check_for_batch(normalized);
    return QueryExecutionSession::use_cached_data(normalized);
}
bool NativeReadSession::cache_lookup_is_noop() const {
    (void)require_policy(fields_.get<6>());
    return cache_manager()->is_empty();
}
void NativeReadSession::analysis_error(e::QueryExecution::Ptr query, c::PlanningFailure::Ptr error) const {
    if (!query || !error) throw std::invalid_argument("native read diagnostics requires actual query and failure");
    auto active = activate();
    auto access = e::CurrentAccess::get();
    access.local(fields_.get<5>())->analysis_error(query, error);
}
} // namespace lemo
