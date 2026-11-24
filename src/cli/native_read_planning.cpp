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
#include "cspark/cli/native_read_planning.hpp"
#include "cspark/cli/planning_request_context.hpp"
#include "cspark/master/query_service.hpp"
#include "cspark/native_planning/fixed_scan.hpp"
#include "cspark/native_planning/catalyst_optimizer_read.hpp"
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/rdd/thread_context.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/common/cancelled.hpp"
#include "cspark/common/log_record.hpp"
#include <iostream>
#include <sstream>
#if defined(__unix__) || defined(__APPLE__)
#include <execinfo.h>
#include <dlfcn.h>
#endif
namespace cspark {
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
public:
    // Null registries are deliberate absence, not an empty builtin registry.
    std::string get_current_database() const override { metadata_unavailable("current database"); }
    void set_current_database(const std::string &) override { metadata_unavailable("database mutation"); }
    void set_current_database_with_name_check(const std::string &,
            const std::function<void(const std::string &)> &) override { metadata_unavailable("database mutation"); }
    c::Expression::Ptr resolve_builtin_or_temp_function(const std::string &, const c::Expression::Children &) const override {
        metadata_unavailable("builtin/temporary function resolution");
    }
    c::Expression::Ptr resolve_persistent_function(const c::FunctionIdentifier &, const c::Expression::Children &) const override {
        metadata_unavailable("persistent function resolution");
    }
    std::shared_ptr<const c::LogicalPlan> resolve_builtin_or_temp_table_function(const std::string &,
            const c::Expression::Children &) const override { metadata_unavailable("table function resolution"); }
    std::shared_ptr<const c::ExpressionInfo> lookup_builtin_or_temp_function(const std::string &) const override {
        metadata_unavailable("builtin/temporary function metadata");
    }
    std::shared_ptr<const c::ExpressionInfo> lookup_builtin_or_temp_table_function(const std::string &) const override {
        metadata_unavailable("table function metadata");
    }
    std::optional<std::shared_ptr<const c::TemporaryViewRelation>> get_raw_local_or_global_temp_view(
            const std::vector<std::string> &) const override { metadata_unavailable("View lookup"); }
    bool is_temp_view(const std::vector<std::string> &) const override { metadata_unavailable("View lookup"); }
};
class BoundCatalogPlugin final : public c::CatalogPlugin {
public:
    void initialize(std::string, c::CaseInsensitiveStringMap) override { metadata_unavailable("plugin initialization"); }
    std::string name() const override { return c::CatalogManager::SESSION_CATALOG_NAME; }
    std::vector<std::string> default_namespace() const override { metadata_unavailable("default namespace"); }
};
class BoundCatalogManager final : public c::CatalogManager {
public:
    BoundCatalogManager() : CatalogManager(std::make_shared<BoundCatalogPlugin>(), std::make_shared<BoundSessionCatalog>()) {}
    std::shared_ptr<c::CatalogPlugin> catalog(const std::string &) override { metadata_unavailable("catalog lookup"); }
    bool is_catalog_registered(const std::string &) override { metadata_unavailable("catalog registration lookup"); }
    std::shared_ptr<c::CatalogPlugin> v2_session_catalog() override { metadata_unavailable("V2 session catalog lookup"); }
    std::shared_ptr<c::CatalogPlugin> current_catalog() override { metadata_unavailable("current catalog"); }
    std::vector<std::string> current_namespace() override { metadata_unavailable("current namespace"); }
    void set_current_namespace(std::vector<std::string>) override { metadata_unavailable("namespace mutation"); }
    void set_current_catalog(const std::string &) override { metadata_unavailable("catalog mutation"); }
    std::vector<std::string> list_catalogs(std::optional<std::string>) const override { metadata_unavailable("catalog listing"); }
    void reset() override { metadata_unavailable("catalog reset"); }
    c::TempVariableManager &temp_variable_manager() override { metadata_unavailable("SQL variable lookup"); }
};
class LogDiagnostics final : public NativeReadAnalysisDiagnostics {
public:
    void analysis_error(const e::QueryExecution &query, std::exception_ptr failure) const override {
        if (!failure) throw std::invalid_argument("analysis diagnostics requires actual failure");
        capture_log([&] {
            LogRecord record("master", "native_read", "ERROR", "analysis_failed");
            // This is QueryExecution's real identity. It is not an invented
            // coordinator query/request ID and is never used for scheduling.
            record.field("query_execution_id", query.id());
            try { std::rethrow_exception(failure); }
            catch (const c::AnalysisException &error) {
                record.field("condition", error.condition).field("sqlstate", error.sql_state).field("message", error.what());
            } catch (const std::exception &error) { record.field("message", error.what()); }
            catch (...) { record.field("non_standard_exception", uint64_t(1)); }
            emit_log(std::clog, std::move(record));
        });
    }
};
class RuntimeCompileSession final : public NativeRDDCompileSession {
public:
    explicit RuntimeCompileSession(std::shared_ptr<NativePlanningRuntime> owner)
        : owner_(std::move(owner)), connection_(owner_->database()) {}
    duckdb::Connection &connection() override { return connection_; }
private:
    const std::shared_ptr<NativePlanningRuntime> owner_;
    duckdb::Connection connection_;
};
class RuntimePlanningServices final : public NativeRDDPlanningServices {
public:
    RuntimePlanningServices(std::shared_ptr<NativePlanningRuntime> runtime, std::shared_ptr<NativeSparkContext> context)
        : runtime_(std::move(runtime)), context_(std::move(context)) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        return std::make_unique<RuntimeCompileSession>(runtime_);
    }
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_;
    const std::shared_ptr<NativeSparkContext> context_;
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
std::shared_ptr<c::CatalogManager> make_bound_native_read_catalog() { return std::make_shared<BoundCatalogManager>(); }
std::shared_ptr<const NativeReadAnalysisDiagnostics> make_native_read_log_diagnostics() { return std::make_shared<LogDiagnostics>(); }
NativeSparkContext::CallSiteCapture native_read_stack_call_site_capture() { return [] { return capture_native_stack(); }; }
NativeReadPlanningApplication::NativeReadPlanningApplication(std::shared_ptr<NativePlanningRuntime> runtime,
        std::shared_ptr<NativeSparkContext> context, std::shared_ptr<c::CatalogManager> catalog,
        std::shared_ptr<c::HintErrorHandler> hints, std::shared_ptr<sql::ExperimentalMethods> experimental,
        std::shared_ptr<const NativeReadAnalysisDiagnostics> diagnostics)
    : planning_heap_(std::make_shared<execution::PlanningHeapHost>()),
      runtime_(require_owner(std::move(runtime), "NativePlanningRuntime")),
      context_(require_owner(std::move(context), "application NativeSparkContext")),
      catalog_(require_owner(std::move(catalog), "CatalogManager")), hints_(require_owner(std::move(hints), "HintErrorHandler")),
      experimental_(require_owner(std::move(experimental), "ExperimentalMethods")),
      diagnostics_(require_owner(std::move(diagnostics), "analysis diagnostics owner")),
      planning_services_(std::make_shared<RuntimePlanningServices>(runtime_, context_)) {}
NativeRDDExecution NativeReadPlanningApplication::compile(const NativeQuery &query, TableCatalog fixed,
        std::shared_ptr<sql::internal::SQLConf> query_conf, NativeReadSessionOptions options,
        physical::SourceDomainSplitProvider split, physical::PlanIdentity identity, physical::SessionId session,
        const PlanningCheck &check_cancelled, const std::optional<Schema> &storage_output_schema) const {
    // There is deliberately no catch/retry path to compile_native_query.
    try {
        if (!query_conf || !split || !check_cancelled || !identity.plan || !session)
            throw std::invalid_argument("native read compilation requires actual configuration, source policy, identities and cancellation check");
        const auto request = PlanningRequestContext::capture(context_, query_conf);
        return planning_heap_->invoke([&](execution::PlanningOwnerAccess &) {
            try {
                auto scope = util::ThreadContext::is_bound() ?
                    PlanningRequestContext::activate_current(context_, query_conf) : request.activate();
                check_cancelled();
                auto connection = std::make_shared<duckdb::Connection>(runtime_->database());
                auto logical = build_catalyst_query(*connection, query, make_native_fixed_read_builder(std::move(fixed), std::move(split)));
                // Exclude unqualified logical families before Session or
                // catalog consumers run; preserve the actual compiler/proof roles.
                validate_native_optimizer_read_plan(*connection, logical, c::OptimizerReadPhase::Before);
                check_cancelled();
                auto native_session = NativeReadSession::create(connection, catalog_, hints_, query_conf, experimental_, planning_services_,
                    diagnostics_, NativeReadCachePolicy::DisabledRegistration, std::move(options));
                auto execution = native_session->execute_plan(std::move(logical));
                auto rdd = execution->to_rdd();
                check_cancelled();
                auto result = lower_native_rdd_execution(rdd, identity, session, storage_output_schema, planning_heap_->dispatcher());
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
            // This preserves the existing query service planning invalid_argument
            // mapping while keeping allocation/engine/internal errors distinguishable.
            catch (const std::invalid_argument &error) { throw ClusterQueryError("0A000", error.what()); }
        });
    } catch (const std::invalid_argument &error) {
        throw ClusterQueryError("0A000", error.what());
    }
}
} // namespace cspark
