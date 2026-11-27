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
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/cache_manager.hpp"
#include "lemo/execution/columnar/cached_batch_serializer.hpp"
#include "lemo/execution/datasources/v2/cache_table_command_host.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/cli/native_read_attachments.hpp"
#include "lemo/cli/native_adaptive_revision_factory.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb.hpp>
namespace lemo::catalyst { class CatalogManager; class HintErrorHandler; }
namespace lemo {
struct NativeRDDExecution;
class PlanningRequestContext;
class ResultActionFactory;
enum class NativeReadCachePolicy { DisabledRegistration, SharedRegistry };
class NativeReadAnalysisDiagnostics : public execution::PlanningHeapObject {
public:
    using Ptr = execution::PlanningBorrow<const NativeReadAnalysisDiagnostics>;
    virtual ~NativeReadAnalysisDiagnostics() = default;
    // Owner-local collaborators receive local views, never a shared graph or
    // an external failure Root hidden in a persistent callback field.
    virtual void analysis_error(execution::QueryExecution::Ptr, catalyst::PlanningFailure::Ptr) const = 0;
protected:
    explicit NativeReadAnalysisDiagnostics(execution::PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
struct NativeReadSessionOptions {
    using LogicalRules = execution::QueryExecutionSession::LogicalRules;
    using ExtendedChecks = std::vector<catalyst::CheckAnalysis::ExtendedCheck>;
    execution::SparkPlannerSettings planner;
    execution::NativeBatchPreparationOptions preparations;
    execution::QueryExecutionSession::LogicalRules normalization_rules;
    using Warning = catalyst::PlanningClosure<void(const std::string &)>;
    std::optional<Warning> warning;
    execution::PlanningBorrow<const execution::adaptive::AdaptiveRulesHolder> adaptive_rules;
    // Query-owned SessionState Analyzer extensions, in source batch order.
    LogicalRules resolution_rules;
    LogicalRules hint_resolution_rules;
    LogicalRules post_hoc_resolution_rules;
    ExtendedChecks extended_check_rules;
    execution::PlanningBorrow<const execution::ScalarSubqueryRuntime> scalar_subquery_runtime;
    execution::PlanningBorrow<const execution::InSubqueryRuntime> in_subquery_runtime;
    execution::PlanningBorrow<const execution::columnar::CacheRuntime> cache_runtime;
    execution::PlanningBorrow<const execution::columnar::CachedBatchSerializer> cache_serializer;
    execution::PlanningBorrow<const execution::CacheManagerHost> cache_host;
    execution::PlanningBorrow<const execution::datasources::v2::CacheTableCommandHost> cache_command_host;
    execution::PlanningBorrow<const execution::datasources::v2::DistributionAndOrderingResolution> write_resolution;
    using StoredRules = typename catalyst::FieldCodec<LogicalRules>::Stored;
    using StoredChecks = typename catalyst::FieldCodec<ExtendedChecks>::Stored;
    using Stored = std::tuple<execution::SparkPlannerSettings::Stored,
        execution::NativeBatchPreparationOptions::Stored,
        std::vector<cppgc::Member<const catalyst::Rule<catalyst::LogicalPlan>>>,
        typename catalyst::FieldCodec<std::optional<Warning>>::Stored,
        cppgc::Member<const execution::adaptive::AdaptiveRulesHolder>,
        StoredRules, StoredRules, StoredRules, StoredChecks,
        cppgc::Member<const execution::ScalarSubqueryRuntime>, cppgc::Member<const execution::InSubqueryRuntime>,
        cppgc::Member<const execution::columnar::CacheRuntime>, cppgc::Member<const execution::columnar::CachedBatchSerializer>,
        cppgc::Member<const execution::CacheManagerHost>, cppgc::Member<const execution::datasources::v2::CacheTableCommandHost>,
        cppgc::Member<const execution::datasources::v2::DistributionAndOrderingResolution>>;
    Stored store(execution::PlanningOwnerAccess &) const;
    static NativeReadSessionOptions read(execution::PlanningOwnerAccess &, const Stored &);
};
class NativeReadSession final : public execution::QueryExecutionSession {
public:
    using Ptr = execution::PlanningBorrow<const NativeReadSession>;
    static Ptr create(execution::PlanningOwnerAccess &, NativeReadConnectionAttachment,
        execution::PlanningBorrow<const catalyst::CatalogManager>, execution::PlanningBorrow<const catalyst::HintErrorHandler>,
        NativeReadSQLConfAttachment, execution::PlanningBorrow<const sql::ExperimentalMethods>,
        execution::PlanningBorrow<const execution::SparkPlanRDDBackend>, NativeReadAnalysisDiagnostics::Ptr,
        NativeReadCachePolicy, NativeReadSessionOptions);
    execution::QueryExecution::Ptr execute_plan(LogicalPtr,
        catalyst::QueryPlanningTracker::Ptr = {}) const;
    execution::QueryExecution::Ptr execute_plan(LogicalPtr, execution::CommandExecutionMode) const override;
    static Ptr active_session();
    // Application opt-in authenticates the actual native Hash graph and Result
    // consumer, without requiring a terminal grouped Final aggregate.
    std::shared_ptr<const ResultActionFactory> make_source_hash_result_action(
        const NativeRDDExecution &, execution::QueryExecution::Ptr, PlanningRequestContext,
        const NativeAdaptiveRevisionDriverDecorator & = {}) const;
    // Explicit bounded source-AQE entries; default Result actions are unchanged.
    std::shared_ptr<const ResultActionFactory> make_source_coalesced_result_action(
        const NativeRDDExecution &, execution::QueryExecution::Ptr, PlanningRequestContext) const;
    // Legacy grouped Final/Partial profile over an authenticated Hash DAG.
    std::shared_ptr<const ResultActionFactory> make_source_chained_hash_result_action(
        const NativeRDDExecution &, execution::QueryExecution::Ptr, PlanningRequestContext) const;
    std::unique_ptr<ActiveScope> activate() const override;
    execution::PlanningBorrow<const catalyst::Analyzer> analyzer() const override;
    execution::PlanningBorrow<const catalyst::Optimizer> optimizer() const override;
    execution::PlanningBorrow<const execution::SparkPlanner> planner() const override;
    std::shared_ptr<const sql::internal::SQLConf> sql_conf() const override;
    execution::PlanningBorrow<const execution::ScalarSubqueryRuntime> scalar_subquery_runtime() const override;
    execution::PlanningBorrow<const execution::InSubqueryRuntime> in_subquery_runtime() const override;
    execution::PlanningBorrow<const execution::adaptive::AdaptiveRulesHolder> adaptive_rules_holder() const override;
    execution::adaptive::AQEOptimizerInputs adaptive_optimizer_inputs() const override;
    std::optional<execution::NativeBatchPreparationOptions> native_batch_preparation_options() const override;
    execution::PlanningBorrow<const execution::SparkPlanRDDBackend> native_rdd_backend() const override;
    LogicalRules plan_normalization_rules() const override;
    catalyst::StatisticsOptions cache_statistics_options() const override;
    execution::PlanningBorrow<const execution::columnar::CacheRuntime> cache_runtime() const override;
    execution::PlanningBorrow<const execution::columnar::CachedBatchSerializer> cached_batch_serializer() const override;
    execution::PlanningBorrow<const execution::CacheManagerHost> cache_manager_host() const override;
    execution::PlanningBorrow<const execution::MetadataOnlyQueryHost> metadata_only_query_host() const override;
    execution::PlanningBorrow<const execution::datasources::v2::DistributionAndOrderingResolution> write_distribution_resolution() const override;
    execution::PlanningBorrow<const execution::datasources::v2::CacheTableCommandHost> cache_table_command_host() const override;
    LogicalPtr use_cached_data(LogicalPtr) const override;
    bool unsupported_operation_check_enabled() const override { return true; }
    void check_for_batch(LogicalPtr) const override;
    void analysis_error(execution::QueryExecution::Ptr, catalyst::PlanningFailure::Ptr) const override;
    void Trace(cppgc::Visitor *) const override;
private:
    friend struct catalyst::NodeFactory<NativeReadSession>;
    using GCArgs = std::tuple<catalyst::QualifiedNative<NativeReadConnectionAttachment>,
        cppgc::Member<const catalyst::CatalogManager>, cppgc::Member<const catalyst::HintErrorHandler>,
        catalyst::QualifiedNative<NativeReadSQLConfAttachment>, cppgc::Member<const sql::ExperimentalMethods>,
        cppgc::Member<const NativeReadAnalysisDiagnostics>, NativeReadCachePolicy, NativeReadSessionOptions::Stored,
        cppgc::Member<const catalyst::Analyzer>, cppgc::Member<const catalyst::Optimizer>,
        cppgc::Member<const execution::SparkPlanner>, cppgc::Member<const execution::SparkPlanRDDBackend>>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, NativeReadConnectionAttachment,
        execution::PlanningBorrow<const catalyst::CatalogManager>, execution::PlanningBorrow<const catalyst::HintErrorHandler>,
        NativeReadSQLConfAttachment, execution::PlanningBorrow<const sql::ExperimentalMethods>,
        execution::PlanningBorrow<const execution::SparkPlanRDDBackend>, NativeReadAnalysisDiagnostics::Ptr,
        NativeReadCachePolicy, NativeReadSessionOptions);
    std::shared_ptr<duckdb::Connection> connection() const { return fields_.get<0>().get().get(); }
    NativeReadSessionOptions options() const;
public:
    NativeReadSession(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : QueryExecutionSession(access), fields_(std::move(args)) {}
private:
    catalyst::PlanningFields<catalyst::QualifiedNative<NativeReadConnectionAttachment>,
        cppgc::Member<const catalyst::CatalogManager>, cppgc::Member<const catalyst::HintErrorHandler>,
        catalyst::QualifiedNative<NativeReadSQLConfAttachment>, cppgc::Member<const sql::ExperimentalMethods>,
        cppgc::Member<const NativeReadAnalysisDiagnostics>, NativeReadCachePolicy, NativeReadSessionOptions::Stored,
        cppgc::Member<const catalyst::Analyzer>, cppgc::Member<const catalyst::Optimizer>,
        cppgc::Member<const execution::SparkPlanner>, cppgc::Member<const execution::SparkPlanRDDBackend>> fields_;
};
} // namespace lemo
