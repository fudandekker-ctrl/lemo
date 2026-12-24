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
#include "lemo/cli/native_read_contracts.hpp"
#include "lemo/execution/plan_subqueries.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/cli/native_read_attachments.hpp"
#include "lemo/cli/native_adaptive_revision_factory.hpp"
#include <duckdb.hpp>

namespace lemo {
namespace native_rdd_execution_detail { class RangeCompilationReuse; }
class NativeReadSession final : public execution::QueryExecutionSession, public execution::ScalarAggregatePlanner {
public:
    std::vector<execution::ScalarAggregatePlanner::Group> merge_scalar_aggregates(
        const catalyst::LogicalPlan::Children &) const override;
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
    std::string binding_environment() const;
    void bind_adaptive_subquery_preparation(
        execution::PlanningBorrow<const execution::adaptive::AdaptiveExecutionContext>,
        execution::PlanningBorrow<const catalyst::Rule<execution::SparkPlan>>) const;
    execution::QueryExecution::PhysicalRules adaptive_subquery_preparations(
        execution::PlanningBorrow<const execution::adaptive::AdaptiveExecutionContext>) const override;
    Ptr cache_session_with_configs_off(const std::vector<std::string> &) const;
    // Automatic admission authenticates the actual native Shuffle graph.
    // Unsupported capabilities return false; invalid lowering identities throw.
    bool supports_source_hash_result_action(const NativeRDDExecution &, execution::QueryExecution::Ptr) const;
    std::shared_ptr<const ResultActionFactory> make_source_hash_result_action(
        const NativeRDDExecution &, execution::QueryExecution::Ptr, PlanningRequestContext,
        const NativeAdaptiveRevisionDriverDecorator & = {},
        std::shared_ptr<native_rdd_execution_detail::RangeCompilationReuse> reuse = {}) const;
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
    execution::PlanningBorrow<const execution::command::ViewCommandHost> view_command_host() const override;
    execution::PlanningBorrow<const execution::command::CommandStringResultRuntime> command_string_result_runtime() const override;
    execution::PlanningBorrow<const execution::datasources::v2::CacheTableCommandHost> cache_table_command_host() const override;
    LogicalPtr use_cached_data(LogicalPtr) const override;
    bool unsupported_operation_check_enabled() const override { return true; }
    void check_for_batch(LogicalPtr) const override;
    void analysis_error(execution::QueryExecution::Ptr, catalyst::PlanningFailure::Ptr) const override;
    void Trace(cppgc::Visitor *) const override;
private:
    bool cache_lookup_is_noop() const override;
    friend struct catalyst::NodeFactory<NativeReadSession>;
    using Grouping = catalyst::FieldCodec<catalyst::ExprUtils::GroupingTypeCheck>::Stored;
    using Log = catalyst::FieldCodec<decltype(catalyst::OptimizerSettings::log_sink)>::Stored;
    using GCArgs = std::tuple<catalyst::QualifiedNative<NativeReadConnectionAttachment>,
        cppgc::Member<const catalyst::CatalogManager>, cppgc::Member<const catalyst::HintErrorHandler>,
        catalyst::QualifiedNative<NativeReadSQLConfAttachment>, cppgc::Member<const sql::ExperimentalMethods>,
        cppgc::Member<const NativeReadAnalysisDiagnostics>, NativeReadCachePolicy, NativeReadSessionOptions::Stored,
        cppgc::Member<const catalyst::Analyzer>, cppgc::Member<const catalyst::Optimizer>,
        cppgc::Member<const execution::SparkPlanner>, cppgc::Member<const execution::SparkPlanRDDBackend>,
        cppgc::Member<const catalyst::OptimizerServices>, Grouping, Log>;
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
    mutable cppgc::Member<const execution::adaptive::AdaptiveExecutionContext> subquery_context_;
    mutable cppgc::Member<const catalyst::Rule<execution::SparkPlan>> subquery_preparation_;
    catalyst::PlanningFields<catalyst::QualifiedNative<NativeReadConnectionAttachment>,
        cppgc::Member<const catalyst::CatalogManager>, cppgc::Member<const catalyst::HintErrorHandler>,
        catalyst::QualifiedNative<NativeReadSQLConfAttachment>, cppgc::Member<const sql::ExperimentalMethods>,
        cppgc::Member<const NativeReadAnalysisDiagnostics>, NativeReadCachePolicy, NativeReadSessionOptions::Stored,
        cppgc::Member<const catalyst::Analyzer>, cppgc::Member<const catalyst::Optimizer>,
        cppgc::Member<const execution::SparkPlanner>, cppgc::Member<const execution::SparkPlanRDDBackend>,
        cppgc::Member<const catalyst::OptimizerServices>, Grouping, Log> fields_;
};
execution::CacheManagerHost::Ptr make_native_read_cache_host(execution::PlanningOwnerAccess &,
    execution::PlanningBorrow<const catalyst::HintErrorHandler>);
} // namespace lemo
