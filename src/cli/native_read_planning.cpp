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
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/native_result_stage.hpp"
#include "lemo/cli/planning_request_context.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/native_planning/catalyst_optimizer_read.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/rdd/thread_context.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/common/log_record.hpp"
#include <iostream>
#include <sstream>
#if defined(__unix__) || defined(__APPLE__)
#include <execinfo.h>
#include <dlfcn.h>
#endif
namespace lemo {
namespace execution {
// This entry returns protocol computations and owner-proxied AQE attachments.
// Other arbitrary NativeRDDExecution producers do not gain an escape guarantee.
template<> struct PlanningOwnerResultTraits<NativeRDDExecution> : std::true_type {};
}

namespace {
namespace c = catalyst;
namespace e = execution;
[[noreturn]] void metadata_unavailable(const char *operation) {
    throw c::UnsupportedMetadataOperation(std::string("bound native read catalog does not provide ") + operation);
}
class BoundSessionCatalog final : public c::SessionCatalog {
    struct GCArgs { BaseGCArgs base; };
    friend struct c::NodeFactory<BoundSessionCatalog>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return {prepare_base(access)}; }
public:
    BoundSessionCatalog(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SessionCatalog(access, std::move(args.base)) {}
    // Null registries are deliberate absence, not an empty builtin registry.
    std::string get_current_database() const override { metadata_unavailable("current database"); }
    void set_current_database(const std::string &) const override { metadata_unavailable("database mutation"); }
    void set_current_database_with_name_check(const std::string &,
            const std::function<void(const std::string &)> &) const override { metadata_unavailable("database mutation"); }
    c::Expression::Ptr resolve_builtin_or_temp_function(const std::string &, const c::Expression::Children &) const override {
        metadata_unavailable("builtin/temporary function resolution");
    }
    c::Expression::Ptr resolve_persistent_function(const c::FunctionIdentifier &, const c::Expression::Children &) const override {
        metadata_unavailable("persistent function resolution");
    }
    e::PlanningBorrow<const c::LogicalPlan> resolve_builtin_or_temp_table_function(const std::string &,
            const c::Expression::Children &) const override { metadata_unavailable("table function resolution"); }
    e::PlanningBorrow<const c::ExpressionInfo> lookup_builtin_or_temp_function(const std::string &) const override {
        metadata_unavailable("builtin/temporary function metadata");
    }
    e::PlanningBorrow<const c::ExpressionInfo> lookup_builtin_or_temp_table_function(const std::string &) const override {
        metadata_unavailable("table function metadata");
    }
    std::optional<e::PlanningBorrow<const c::TemporaryViewRelation>> get_raw_local_or_global_temp_view(
            const std::vector<std::string> &) const override { metadata_unavailable("View lookup"); }
    bool is_temp_view(const std::vector<std::string> &) const override { metadata_unavailable("View lookup"); }
};
class BoundCatalogPlugin final : public c::CatalogPlugin {
    struct GCArgs {};
    friend struct c::NodeFactory<BoundCatalogPlugin>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    BoundCatalogPlugin(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : CatalogPlugin(access) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { metadata_unavailable("plugin initialization"); }
    std::string name() const override { return c::CatalogManager::SESSION_CATALOG_NAME; }
    std::vector<std::string> default_namespace() const override { metadata_unavailable("default namespace"); }
};
class BoundCatalogManager final : public c::CatalogManager {
    struct GCArgs { BaseGCArgs base; };
    friend struct c::NodeFactory<BoundCatalogManager>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) {
        auto plugin = c::NodeFactory<BoundCatalogPlugin>::make(access);
        auto session = c::NodeFactory<BoundSessionCatalog>::make(access);
        auto settings = c::NodeFactory<c::CatalogManagerSettings>::make(access);
        return {prepare_base(access, plugin, session, settings)};
    }
public:
    BoundCatalogManager(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : CatalogManager(access, std::move(args.base)) {}
    e::PlanningBorrow<const c::CatalogPlugin> catalog(const std::string &) const override { metadata_unavailable("catalog lookup"); }
    bool is_catalog_registered(const std::string &) const override { metadata_unavailable("catalog registration lookup"); }
    e::PlanningBorrow<const c::CatalogPlugin> v2_session_catalog() const override { metadata_unavailable("V2 session catalog lookup"); }
    e::PlanningBorrow<const c::CatalogPlugin> current_catalog() const override { metadata_unavailable("current catalog"); }
    std::vector<std::string> current_namespace() const override { metadata_unavailable("current namespace"); }
    void set_current_namespace(std::vector<std::string>) const override { metadata_unavailable("namespace mutation"); }
    void set_current_catalog(const std::string &) const override { metadata_unavailable("catalog mutation"); }
    std::vector<std::string> list_catalogs(std::optional<std::string>) const override { metadata_unavailable("catalog listing"); }
    void reset() const override { metadata_unavailable("catalog reset"); }
    e::PlanningBorrow<const c::TempVariableManager> temp_variable_manager() const override { metadata_unavailable("SQL variable lookup"); }
};
class BoundReadHintErrorHandler final : public c::HintErrorHandler {
    struct GCArgs {};
    friend struct c::NodeFactory<BoundReadHintErrorHandler>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    BoundReadHintErrorHandler(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : HintErrorHandler(access) {}
    void hint_not_recognized(const std::string &, const std::vector<c::Expression::Ptr> &) const override { reject(); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) const override { reject(); }
    void join_not_found_for_join_hint(const c::HintInfo &) const override { reject(); }
    void join_hint_not_supported(const c::HintInfo &, const std::string &) const override { reject(); }
    void hint_overridden(const c::HintInfo &) const override { reject(); }
private:
    [[noreturn]] static void reject() { throw ClusterQueryError("0A000", "Spark native bound read does not provide hint resolution"); }
};
class LogDiagnostics final : public NativeReadAnalysisDiagnostics {
    struct GCArgs {};
    friend struct c::NodeFactory<LogDiagnostics>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    LogDiagnostics(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : NativeReadAnalysisDiagnostics(access) {}
    void analysis_error(e::QueryExecution::Ptr query, c::PlanningFailure::Ptr failure) const override {
        if (!query || !failure) throw std::invalid_argument("analysis diagnostics requires actual query and failure");
        capture_log([&] {
            auto access = e::CurrentAccess::get();
            auto handle = c::PlanningFailure::export_handle(access, failure);
            const auto message = handle.formatted_message();
            LogRecord record("master", "native_read", "ERROR", "analysis_failed");
            record.field("query_execution_id", query->id());
            if (const auto &value = failure->value())
                record.field("condition", value->condition()).field("sqlstate", value->sql_state());
            record.field("message", message);
            emit_log(std::clog, std::move(record));
        });
    }
};
template<class T> std::shared_ptr<T> require_owner(std::shared_ptr<T> owner, const char *role) {
    if (!owner) throw std::invalid_argument(std::string("native read planning requires ") + role);
    return owner;
}
util::CallSite capture_native_stack() {
#if defined(__unix__) || defined(__APPLE__)
    void *frames[64];
    const auto count = ::backtrace(frames, 64);
    if (count <= 0) throw std::runtime_error("native call-site stack capture failed");
    std::ostringstream stack;
    std::string first;
    for (int i = 1; i < count; ++i) {
        Dl_info info{};
        std::ostringstream frame;
        if (::dladdr(frames[i], &info)) {
            if (info.dli_fname) frame << info.dli_fname << ' ';
            if (info.dli_sname) frame << info.dli_sname << ' ';
        }
        frame << frames[i]; // Actual address remains valid diagnostic evidence without symbols.
        if (first.empty()) first = frame.str();
        stack << frame.str() << '\n';
    }
    if (first.empty()) throw std::runtime_error("native call-site stack contained no caller frame");
    return {std::move(first), stack.str()};
#else
    throw std::runtime_error("native call-site stack capture is unavailable on this platform");
#endif
}
} // namespace
e::PlanningBorrow<const c::CatalogManager> make_bound_native_read_catalog(e::PlanningOwnerAccess &access) { return c::NodeFactory<BoundCatalogManager>::make(access); }
NativeReadAnalysisDiagnostics::Ptr make_native_read_log_diagnostics(e::PlanningOwnerAccess &access) { return c::NodeFactory<LogDiagnostics>::make(access); }
NativeSparkContext::NativeCallSiteCapture native_read_stack_call_site_capture() { return &capture_native_stack; }
NativeReadPlanningApplication::NativeReadPlanningApplication(std::shared_ptr<NativePlanningRuntime> runtime,
        std::shared_ptr<NativeSparkContext> context)
    : planning_heap_(std::make_shared<e::PlanningHeapHost>()),
      runtime_(require_owner(std::move(runtime), "NativePlanningRuntime")),
      context_(require_owner(std::move(context), "application NativeSparkContext")),
      planning_services_(NativePlanningServicesAttachment::create_runtime(runtime_, context_)) {
    planning_heap_->invoke([&](e::PlanningOwnerAccess &access) {
        roots_.catalog = access.export_root(make_bound_native_read_catalog(access));
        roots_.hints = access.export_root(access.cast<const c::HintErrorHandler>(c::NodeFactory<BoundReadHintErrorHandler>::make(access)));
        roots_.experimental = access.export_root(c::NodeFactory<sql::ExperimentalMethods>::make(access));
        roots_.diagnostics = access.export_root(make_native_read_log_diagnostics(access));
    });
}
NativeReadPlanningApplication::NativeReadPlanningApplication(std::shared_ptr<NativePlanningRuntime> runtime,
        std::shared_ptr<NativeSparkContext> context, std::shared_ptr<e::PlanningHeapHost> host, NativeReadPlanningRoots roots)
    : planning_heap_(require_owner(std::move(host), "application planning heap")),
      runtime_(require_owner(std::move(runtime), "NativePlanningRuntime")),
      context_(require_owner(std::move(context), "application NativeSparkContext")),
      planning_services_(NativePlanningServicesAttachment::create_runtime(runtime_, context_)), roots_(std::move(roots)) {
    if (!roots_.catalog || !roots_.hints || !roots_.experimental || !roots_.diagnostics)
        throw std::invalid_argument("native read planning requires all actual collaborator roots");
    planning_heap_->invoke([&](e::PlanningOwnerAccess &access) {
        (void)access.borrow(roots_.catalog); (void)access.borrow(roots_.hints);
        (void)access.borrow(roots_.experimental); (void)access.borrow(roots_.diagnostics);
    });
}
NativeRDDExecution NativeReadPlanningApplication::compile(const NativeQuery &query, TableCatalog fixed,
        std::shared_ptr<sql::internal::SQLConf> query_conf, Configure configure,
        physical::PlanIdentity identity, physical::SessionId session, const PlanningCheck &check_cancelled,
        const std::optional<Schema> &storage_output_schema) const {
    try {
        if (!query_conf || !configure || !check_cancelled || !identity.plan || !session)
            throw std::invalid_argument("native read compilation requires actual configuration, source policy, identities and cancellation check");
        const auto request = PlanningRequestContext::capture(context_, query_conf);
        return planning_heap_->invoke([&, fixed = std::move(fixed), configure = std::move(configure)](e::PlanningOwnerAccess &access) mutable {
            try {
                auto scope = util::ThreadContext::is_bound() ?
                    PlanningRequestContext::activate_current(context_, query_conf) : request.activate();
                check_cancelled();
                auto configuration = configure(access);
                auto connection = NativePlanningConnection::create(std::make_unique<duckdb::Connection>(runtime_->database()));
                auto builder = configuration.split ? make_native_fixed_read_builder(access, std::move(fixed), configuration.split) :
                    make_native_fixed_read_builder(access, std::move(fixed));
                auto logical = build_catalyst_query(*connection.get(), query, std::move(builder));
                validate_native_optimizer_read_plan(*connection.get(), logical, c::OptimizerReadPhase::Before);
                check_cancelled();
                auto backend = c::NodeFactory<NativeSparkPlanRDDBackend>::make(access, planning_services_);
                auto native_session = NativeReadSession::create(access, connection, access.borrow(roots_.catalog), access.borrow(roots_.hints),
                    NativeReadSQLConfAttachment::acquire(query_conf), access.borrow(roots_.experimental), backend,
                    access.borrow(roots_.diagnostics), NativeReadCachePolicy::DisabledRegistration, std::move(configuration.session));
                auto execution = native_session->execute_plan(logical);
                auto rdd = execution->to_rdd();
                check_cancelled();
                auto result = lower_native_rdd_execution(rdd, identity, session, storage_output_schema, access.dispatcher());
                result.query.result_action_factory = make_native_result_action_factory(access, result, rdd,
                    native_session, request);
                check_cancelled();
                return result;
            } catch (const Cancelled &) { throw; }
            catch (const ClusterQueryError &) { throw; }
            catch (const c::AnalysisException &error) { throw ClusterQueryError(error.sql_state, error.what()); }
            catch (const c::UnsupportedAnalysisPath &error) { throw ClusterQueryError("0A000", error.what()); }
            catch (const c::UnsupportedOptimizerPath &error) { throw ClusterQueryError("0A000", error.what()); }
            catch (const c::UnsupportedMetadataOperation &error) { throw ClusterQueryError("0A000", error.what()); }
            catch (const c::UnsupportedScanPath &error) { throw ClusterQueryError("0A000", error.what()); }
            catch (const e::UnsupportedQueryExecutionPath &error) { throw ClusterQueryError("0A000", error.what()); }
            catch (const e::UnsupportedNativePreparation &error) { throw ClusterQueryError("0A000", error.what()); }
            catch (const std::invalid_argument &error) { throw ClusterQueryError("0A000", error.what()); }
        });
    } catch (const std::invalid_argument &error) { throw ClusterQueryError("0A000", error.what()); }
}
} // namespace lemo
