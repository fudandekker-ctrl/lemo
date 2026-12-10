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
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/query_planning_tracker.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/rules/planning_rules_settings.hpp"
#include "lemo/catalyst/analysis/planning_stage_state.hpp"
#include "lemo/execution/query_execution_errors.hpp"
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/planning_rdd.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include <optional>
namespace lemo::catalyst { class Analyzer; class Optimizer; class RuntimeFilterBackend; class ScalarSubqueryAggregateSupport; }
namespace lemo::sql::internal { class SQLConf; }

namespace lemo::execution::python { class PythonUDFTypeSupport; }
namespace lemo::execution::adaptive {
class AdaptiveExecutionContext;
class AdaptiveRulesHolder;
class CostEvaluator;
struct AQEOptimizerInputs;
}

namespace lemo::execution {
class SparkPlanner;
class QueryExecution;
class SQLExecution;
class CacheManager;
class CacheManagerHost;
namespace columnar { class CachedBatchSerializer; class CacheRuntime; }
class MetadataOnlyQueryHost;
namespace command { class CommandStringResultRuntime; class ViewCommandHost; }
namespace datasources { class VariantScanHost; }
namespace datasources::v2 {
class CacheTableCommandHost;
class DistributionAndOrderingResolution;
class ScanAggregatePushdownResolution;
class LegacyFilterTranslation;
}
class ScalarSubqueryRuntime;
class InSubqueryRuntime;

enum class CommandExecutionMode { Skip, NonRoot, All };
enum class CacheSubstitution { Enabled, Bypassed };
enum class ShuffleCleanupMode { DoNotCleanup, SkipMigration, RemoveShuffleFiles };
class QueryExecutionSession : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const QueryExecutionSession>;
    using LogicalPtr = catalyst::LogicalPlan::Ptr;
    using LogicalRules = std::vector<PlanningBorrow<const catalyst::Rule<catalyst::LogicalPlan>>>;
    class ActiveScope { public: virtual ~ActiveScope() = default; };
    virtual ~QueryExecutionSession() = default;
    virtual std::unique_ptr<ActiveScope> activate() const = 0;
    // SparkSession.withActive: lexical owner-thread binding around the native
    // Session/SQLConf scope. It is never an inherited Task-thread attachment.
    std::unique_ptr<ActiveScope> activate_query() const;
    static Ptr active_session();
    virtual PlanningBorrow<const catalyst::Analyzer> analyzer() const = 0;
    virtual PlanningBorrow<const catalyst::Optimizer> optimizer() const = 0;
    virtual PlanningBorrow<const SparkPlanner> planner() const = 0;
    // Source SessionState.executePlan and SparkSession.sparkContext. These
    // retain the real query host; nested commands do not create a new runtime.
    virtual PlanningBorrow<const QueryExecution> execute_plan(LogicalPtr, CommandExecutionMode) const;
    virtual std::shared_ptr<SparkContext> spark_context() const;
    virtual int32_t leaf_node_default_parallelism() const;
    virtual std::optional<NativeBatchPreparationOptions> native_batch_preparation_options() const { return {}; }
    virtual PlanningBorrow<const SparkPlanRDDBackend> native_rdd_backend() const { return {}; }
    virtual std::shared_ptr<const sql::internal::SQLConf> sql_conf() const = 0;
    virtual PlanningBorrow<const ScalarSubqueryRuntime> scalar_subquery_runtime() const { return {}; }
    virtual PlanningBorrow<const InSubqueryRuntime> in_subquery_runtime() const { return {}; }
    // Source SessionState.adaptiveRulesHolder: these are extensions, never
    // replacements for the controller's default rule groups.
    virtual PlanningBorrow<const adaptive::AdaptiveRulesHolder> adaptive_rules_holder() const;
    virtual adaptive::AQEOptimizerInputs adaptive_optimizer_inputs() const;
    // Source preparations(session, InsertAdaptiveSparkPlan(context), subquery=true).
    // Until the complete native assembly is installed there is no reduced list.
    virtual std::vector<PlanningBorrow<const catalyst::Rule<SparkPlan>>> adaptive_subquery_preparations(
        PlanningBorrow<const adaptive::AdaptiveExecutionContext>) const {
        throw UnsupportedQueryExecutionPath("complete adaptive subquery preparations unavailable");
    }
    virtual int32_t adaptive_default_parallelism() const {
        throw UnsupportedQueryExecutionPath("actual adaptive runtime defaultParallelism unavailable");
    }
    // C++ host adapter for a configured custom evaluator. No JVM reflection
    // and no fallback to SimpleCostEvaluator when a requested class is absent.
    virtual PlanningBorrow<const adaptive::CostEvaluator> adaptive_cost_evaluator(const std::string &) const;
    virtual LogicalRules plan_normalization_rules() const = 0;
    virtual catalyst::StatisticsOptions cache_statistics_options() const;
    virtual PlanningBorrow<const CacheManager> cache_manager() const;
    virtual PlanningBorrow<const CacheManagerHost> cache_manager_host() const { return {}; }
    virtual PlanningBorrow<const MetadataOnlyQueryHost> metadata_only_query_host() const { return {}; }
    virtual PlanningBorrow<const command::ViewCommandHost> view_command_host() const { return {}; }
    virtual PlanningBorrow<const command::CommandStringResultRuntime> command_string_result_runtime() const { return {}; }
    virtual PlanningBorrow<const catalyst::RuntimeFilterBackend> runtime_filter_backend() const { return {}; }
    virtual PlanningBorrow<const catalyst::ScalarSubqueryAggregateSupport> scalar_subquery_aggregate_support() const { return {}; }
    virtual PlanningBorrow<const python::PythonUDFTypeSupport> python_udf_type_support() const { return {}; }
    virtual PlanningBorrow<const datasources::VariantScanHost> variant_scan_host() const { return {}; }
    virtual PlanningBorrow<const datasources::v2::ScanAggregatePushdownResolution> scan_aggregate_pushdown_resolution() const { return {}; }
    virtual PlanningBorrow<const datasources::v2::LegacyFilterTranslation> legacy_scan_filter_translation() const { return {}; }
    virtual PlanningBorrow<const datasources::v2::DistributionAndOrderingResolution> write_distribution_resolution() const { return {}; }
    virtual PlanningBorrow<const columnar::CachedBatchSerializer> cached_batch_serializer() const;
    virtual PlanningBorrow<const columnar::CacheRuntime> cache_runtime() const { return {}; }
    virtual PlanningBorrow<const datasources::v2::CacheTableCommandHost> cache_table_command_host() const { return {}; }
    virtual LogicalPtr use_cached_data(LogicalPtr) const;
    virtual bool unsupported_operation_check_enabled() const = 0;
    virtual void check_for_batch(LogicalPtr) const = 0;
    virtual void analysis_error(PlanningBorrow<const QueryExecution>, catalyst::PlanningFailure::Ptr) const = 0;
    void Trace(cppgc::Visitor *) const override;
protected:
    explicit QueryExecutionSession(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
private:
    friend class QueryExecution;
    virtual bool cache_lookup_is_noop() const { return false; }
    mutable cppgc::Member<const adaptive::AdaptiveRulesHolder> adaptive_rules_;
};
// Same phase ordering as Spark QueryExecution, with owner-local stage state.
// No initializer closure, external Root facade or raw exception_ptr is cached.
class QueryExecution : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const QueryExecution>;
    using LogicalPtr = catalyst::LogicalPlan::Ptr;
    using PhysicalPtr = SparkPlan::Ptr;
    using LogicalRules = QueryExecutionSession::LogicalRules;
    using PhysicalRules = std::vector<PlanningBorrow<const catalyst::Rule<SparkPlan>>>;
    virtual ~QueryExecution() = default;
    QueryExecution(const QueryExecution &) = delete;
    QueryExecution &operator=(const QueryExecution &) = delete;
    int64_t id() const { return fields_.get<6>(); }
    QueryExecutionSession::Ptr session() const;
    CommandExecutionMode command_execution_mode() const { return fields_.get<3>(); }
    ShuffleCleanupMode shuffle_cleanup_mode() const { return fields_.get<4>(); }
    LogicalPtr logical() const;
    PlanningBorrow<const QueryExecution> without_cache_substitution() const;
    catalyst::QueryPlanningTracker::Ptr tracker() const;
    bool is_lazy_analysis() const;
    LogicalPtr analyzed() const;
    LogicalPtr command_executed() const;
    LogicalPtr normalized() const;
    LogicalPtr with_cached_data() const;
    LogicalPtr optimized_plan() const;
    PhysicalPtr spark_plan() const;
    PhysicalPtr executed_plan(PlanningBorrow<const adaptive::AdaptiveExecutionContext> = {}) const;
    PlanningRDD::Ptr to_rdd() const;
    void assert_analyzed() const;
    void assert_supported() const;
    void assert_command_executed() const { (void)command_executed(); }
    void assert_optimized() const { (void)optimized_plan(); }
    void assert_spark_plan_prepared() const { (void)spark_plan(); }
    void assert_executed_plan_prepared() const { (void)executed_plan(); }
    static LogicalPtr normalize(const QueryExecutionSession &, const LogicalPtr &,
        const catalyst::QueryPlanningTracker * = nullptr, catalyst::PlanChangeLogSettings = {});
    static PhysicalPtr create_spark_plan(const SparkPlanner &, const LogicalPtr &);
    // Source static preparation sequence; JVM local transitions/codegen are
    // owned by the DuckDB Task backend, not installed as identity rules.
    static PhysicalRules preparations(QueryExecutionSession::Ptr,
        PlanningBorrow<const catalyst::Rule<SparkPlan>> adaptive_rule = {}, bool subquery = false);
    static PhysicalPtr prepare_executed_plan(QueryExecutionSession::Ptr, PhysicalPtr);
    static PhysicalPtr prepare_executed_plan(QueryExecutionSession::Ptr, LogicalPtr);
    static PhysicalPtr prepare_executed_plan(QueryExecutionSession::Ptr, LogicalPtr,
        PlanningBorrow<const adaptive::AdaptiveExecutionContext>);
    static PhysicalPtr prepare_for_execution(const PhysicalRules &, const PhysicalPtr &,
        catalyst::PlanChangeLogSettings = {});
    void Trace(cppgc::Visitor *) const override;
protected:
    using BaseGCArgs = std::tuple<cppgc::Member<const QueryExecutionSession>, cppgc::Member<const catalyst::LogicalPlan>,
        cppgc::Member<const catalyst::QueryPlanningTracker>, CommandExecutionMode, ShuffleCleanupMode,
        catalyst::PlanningPlanChangeLogSettings::Stored, int64_t, CacheSubstitution>;
    static BaseGCArgs prepare_base(PlanningOwnerAccess &, QueryExecutionSession::Ptr, LogicalPtr,
        catalyst::QueryPlanningTracker::Ptr = {}, CommandExecutionMode = CommandExecutionMode::All,
        ShuffleCleanupMode = ShuffleCleanupMode::DoNotCleanup, catalyst::PlanningPlanChangeLogSettings = {},
        CacheSubstitution = CacheSubstitution::Enabled);
    virtual PlanningBorrow<const SparkPlanner> planner() const;
    virtual PhysicalRules preparations() const;
    template<class F> decltype(auto) execute_phase(const std::string &phase, F &&action) const {
        auto active = session()->activate_query();
        if (!active) throw UnsupportedQueryExecutionPath("session activation scope unavailable");
        return tracker()->measure_phase(phase, std::forward<F>(action));
    }
private:
    friend class adaptive::AdaptiveExecutionContext;
    class NativeBatchProfile final : public PlanningHeapObject {
    public:
        std::optional<NativeBatchPreparationOptions> options() const;
        PlanningBorrow<const SparkPlanRDDBackend> backend() const;
        void Trace(cppgc::Visitor *) const override;
    private:
        friend struct catalyst::NodeFactory<NativeBatchProfile>;
        using GCArgs = std::tuple<std::optional<NativeBatchPreparationOptions::Stored>, cppgc::Member<const SparkPlanRDDBackend>>;
        static GCArgs prepare(PlanningOwnerAccess &, std::optional<NativeBatchPreparationOptions>, PlanningBorrow<const SparkPlanRDDBackend>);
    public:
        NativeBatchProfile(PlanningOwnerAccess &access, GCArgs &&args) noexcept
            : PlanningHeapObject(access), fields_(std::move(args)) {}
    private:
        catalyst::PlanningFields<std::optional<NativeBatchPreparationOptions::Stored>, cppgc::Member<const SparkPlanRDDBackend>> fields_;
    };
    catalyst::PlanChangeLogSettings log_settings() const;
    PlanningBorrow<const NativeBatchProfile> native_batch_profile() const;
    LogicalPtr eagerly_execute_commands(const LogicalPtr &) const;
    friend struct catalyst::NodeFactory<QueryExecution>;
    using GCArgs = BaseGCArgs;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, LogicalPtr,
        catalyst::QueryPlanningTracker::Ptr = {}, CommandExecutionMode = CommandExecutionMode::All,
        ShuffleCleanupMode = ShuffleCleanupMode::DoNotCleanup, catalyst::PlanningPlanChangeLogSettings = {},
        CacheSubstitution = CacheSubstitution::Enabled);
public:
    QueryExecution(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args)) {}
private:
    catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>, cppgc::Member<const catalyst::LogicalPlan>,
        cppgc::Member<const catalyst::QueryPlanningTracker>, CommandExecutionMode, ShuffleCleanupMode,
        catalyst::PlanningPlanChangeLogSettings::Stored, int64_t, CacheSubstitution> fields_;
    mutable bool is_lazy_analysis_ready_ = false, is_lazy_analysis_ = false;
    mutable catalyst::PlanningStageState<NativeBatchProfile> native_batch_profile_;
    mutable catalyst::PlanningStageState<catalyst::LogicalPlan> analyzed_, command_executed_, normalized_, cached_, optimized_;
    mutable catalyst::PlanningStageState<SparkPlan> spark_, executed_;
    mutable bool execution_preparation_started_ = false;
    mutable cppgc::Member<const adaptive::AdaptiveExecutionContext> executed_pruning_context_;
    mutable catalyst::PlanningStageState<PlanningRDD> rdd_;
};
} // namespace lemo::execution
