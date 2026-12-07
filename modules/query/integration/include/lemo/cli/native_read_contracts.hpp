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
#include "lemo/catalyst/analysis/relation_resolution.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/sql/internal/sql_conf.hpp"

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
    execution::PlanningBorrow<const execution::command::ViewCommandHost> view_host;
    using ViewLookup = catalyst::RelationResolutionSettings::LookupPersistentView;
    ViewLookup persistent_view_lookup;
    // Enabled by hosts that supply a session-owned catalog manager for commands.
    bool catalog_commands = false;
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
        cppgc::Member<const execution::datasources::v2::DistributionAndOrderingResolution>,
        cppgc::Member<const execution::command::ViewCommandHost>, catalyst::FieldCodec<ViewLookup>::Stored, bool>;
    Stored store(execution::PlanningOwnerAccess &) const;
    static NativeReadSessionOptions read(execution::PlanningOwnerAccess &, const Stored &);
};
} // namespace lemo
