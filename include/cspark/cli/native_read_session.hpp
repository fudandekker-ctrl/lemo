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
#include "cspark/execution/query_execution.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/sql/internal/sql_conf.hpp"
#include <duckdb.hpp>
namespace cspark::catalyst { class CatalogManager; class HintErrorHandler; }
namespace cspark {
class NativeRDDPlanningServices;
// Explicit bounded policy: this session cannot register caches and has no
// registered entries. This is not an implementation of Spark CacheManager.
enum class NativeReadCachePolicy { DisabledRegistration };
class NativeReadAnalysisDiagnostics {
public:
    virtual ~NativeReadAnalysisDiagnostics() = default;
    // Entry owns the real diagnostic side effects; Session never substitutes a
    // no-op or claims a complete SQLExecution/listener lifecycle.
    virtual void analysis_error(const execution::QueryExecution &, std::exception_ptr) const = 0;
};
struct NativeReadSessionOptions {
    execution::SparkPlannerSettings planner;
    execution::NativeBatchPreparationOptions preparations;
    execution::QueryExecutionSession::LogicalRules normalization_rules;
};
// Entry-owned composition of original source roles. Construction requires the
// real catalog/context/task/diagnostic owners; no namespace, builtin registry,
// SQLConfRuntime, call-site or application Context is synthesized here.
class NativeReadSession final : public execution::QueryExecutionSession,
        public std::enable_shared_from_this<NativeReadSession> {
public:
    using Ptr = std::shared_ptr<NativeReadSession>;
    static Ptr create(std::shared_ptr<duckdb::Connection>,
        std::shared_ptr<catalyst::CatalogManager>, std::shared_ptr<catalyst::HintErrorHandler>,
        std::shared_ptr<sql::internal::SQLConf>, std::shared_ptr<sql::ExperimentalMethods>,
        std::shared_ptr<const NativeRDDPlanningServices>, std::shared_ptr<const NativeReadAnalysisDiagnostics>,
        NativeReadCachePolicy, NativeReadSessionOptions);
    // Source SessionState.executePlan, with original QueryExecution phase and
    // LazyTry ownership. Requires shared ownership established by create().
    std::shared_ptr<execution::QueryExecution> execute_plan(LogicalPtr,
        std::shared_ptr<catalyst::QueryPlanningTracker> = {}) const;
    static std::shared_ptr<const NativeReadSession> active_session();
    std::unique_ptr<ActiveScope> activate() const override;
    std::shared_ptr<const catalyst::Analyzer> analyzer() const override { return analyzer_; }
    std::shared_ptr<const catalyst::Optimizer> optimizer() const override { return optimizer_; }
    std::shared_ptr<const execution::SparkPlanner> planner() const override { return planner_; }
    std::shared_ptr<const sql::internal::SQLConf> sql_conf() const override { return query_conf_; }
    std::optional<execution::NativeBatchPreparationOptions> native_batch_preparation_options() const override { return options_.preparations; }
    std::shared_ptr<const execution::SparkPlanRDDBackend> native_rdd_backend() const override { return rdd_backend_; }
    LogicalRules plan_normalization_rules() const override { return options_.normalization_rules; }
    LogicalPtr use_cached_data(const LogicalPtr &) const override;
    bool unsupported_operation_check_enabled() const override { return true; }
    void check_for_batch(const LogicalPtr &) const override;
    void analysis_error(const execution::QueryExecution &, std::exception_ptr) const override;
private:
    NativeReadSession(std::shared_ptr<duckdb::Connection>,
        std::shared_ptr<catalyst::CatalogManager>, std::shared_ptr<catalyst::HintErrorHandler>,
        std::shared_ptr<sql::internal::SQLConf>, std::shared_ptr<sql::ExperimentalMethods>,
        std::shared_ptr<const NativeRDDPlanningServices>, std::shared_ptr<const NativeReadAnalysisDiagnostics>,
        NativeReadCachePolicy, NativeReadSessionOptions);
    const std::shared_ptr<duckdb::Connection> connection_;
    const std::shared_ptr<catalyst::CatalogManager> catalog_;
    const std::shared_ptr<catalyst::HintErrorHandler> hints_;
    const std::shared_ptr<sql::internal::SQLConf> query_conf_;
    const std::shared_ptr<sql::ExperimentalMethods> experimental_;
    const std::shared_ptr<const NativeRDDPlanningServices> planning_services_;
    const std::shared_ptr<const NativeReadAnalysisDiagnostics> diagnostics_;
    const NativeReadCachePolicy cache_policy_;
    const NativeReadSessionOptions options_;
    const std::shared_ptr<const catalyst::Analyzer> analyzer_;
    const std::shared_ptr<const catalyst::Optimizer> optimizer_;
    const std::shared_ptr<const execution::SparkPlanner> planner_;
    const std::shared_ptr<const execution::SparkPlanRDDBackend> rdd_backend_;
};
} // namespace cspark
