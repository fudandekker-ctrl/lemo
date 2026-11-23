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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/query_planning_tracker.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/util/lazy_try.hpp"
#include "cspark/execution/spark_plan.hpp"
#include "cspark/execution/native_preparations.hpp"
#include <optional>
namespace cspark::catalyst { class Analyzer; class Optimizer; }
namespace cspark::sql::internal { class SQLConf; }
namespace cspark::execution {
class SparkPlanner;
class QueryExecution;
class UnsupportedQueryExecutionPath : public std::runtime_error {
public:
    explicit UnsupportedQueryExecutionPath(const std::string &path)
        : std::runtime_error("Unsupported QueryExecution path: " + path) {}
};
enum class CommandExecutionMode { Skip, NonRoot, All };
enum class ShuffleCleanupMode { DoNotCleanup, SkipMigration, RemoveShuffleFiles };
// Typed session facade for the source SparkSession/SessionState/SharedState
// collaborators. PG/query composition supplies its scope and existing owners;
// QueryExecution remains the sole owner of phase ordering and lazy results.
class QueryExecutionSession {
public:
    using LogicalPtr = catalyst::LogicalPlan::Ptr;
    using LogicalRules = std::vector<std::shared_ptr<const catalyst::Rule<catalyst::LogicalPlan>>>;
    class ActiveScope { public: virtual ~ActiveScope() = default; };
    virtual ~QueryExecutionSession() = default;
    virtual std::unique_ptr<ActiveScope> activate() const = 0;
    virtual std::shared_ptr<const catalyst::Analyzer> analyzer() const = 0;
    virtual std::shared_ptr<const catalyst::Optimizer> optimizer() const = 0;
    virtual std::shared_ptr<const SparkPlanner> planner() const = 0;
    // Explicit bounded native profile; absence preserves the general default
    // refusal/preparations path. QueryExecution freezes both providers once in
    // its existing planning phase, never a replaceable stage-rule vector.
    virtual std::optional<NativeBatchPreparationOptions> native_batch_preparation_options() const { return {}; }
    virtual std::shared_ptr<const SparkPlanRDDBackend> native_rdd_backend() const { return {}; }
    virtual std::shared_ptr<const sql::internal::SQLConf> sql_conf() const = 0;
    virtual LogicalRules plan_normalization_rules() const = 0;
    // Delegates to the session's cache owner, never an optimizer fallback.
    virtual LogicalPtr use_cached_data(const LogicalPtr &) const = 0;
    virtual bool unsupported_operation_check_enabled() const = 0;
    virtual void check_for_batch(const LogicalPtr &) const = 0;
    // Source SQLExecution.withNewExecutionIdOnError side effects. Caller rethrows.
    virtual void analysis_error(const QueryExecution &, std::exception_ptr) const = 0;
};
// QueryExecution.scala:61-280,569-594,660-681. Phase caches use LazyTry;
// incomplete command/result, default preparation and RDD-context paths refuse.
class QueryExecution {
public:
    using LogicalPtr = catalyst::LogicalPlan::Ptr;
    using PhysicalPtr = SparkPlan::Ptr;
    using LogicalRules = QueryExecutionSession::LogicalRules;
    using PhysicalRules = std::vector<std::shared_ptr<const catalyst::Rule<SparkPlan>>>;
    QueryExecution(std::shared_ptr<const QueryExecutionSession>, LogicalPtr,
        std::shared_ptr<catalyst::QueryPlanningTracker> = {},
        CommandExecutionMode = CommandExecutionMode::All,
        ShuffleCleanupMode = ShuffleCleanupMode::DoNotCleanup,
        catalyst::PlanChangeLogSettings = {});
    virtual ~QueryExecution() = default;
    QueryExecution(const QueryExecution &) = delete;
    QueryExecution &operator=(const QueryExecution &) = delete;
    int64_t id() const { return id_; }
    CommandExecutionMode command_execution_mode() const { return mode_; }
    ShuffleCleanupMode shuffle_cleanup_mode() const { return shuffle_cleanup_mode_; }
    const LogicalPtr &logical() const { return logical_; }
    catalyst::QueryPlanningTracker &tracker() const { return *tracker_; }
    bool is_lazy_analysis() const;
    LogicalPtr analyzed() const { return lazy_analyzed_.get(); }
    LogicalPtr command_executed() const { return lazy_command_executed_.get(); }
    LogicalPtr normalized() const { return lazy_normalized_.get(); }
    LogicalPtr with_cached_data() const { return lazy_with_cached_data_.get(); }
    LogicalPtr optimized_plan() const { return lazy_optimized_plan_.get(); }
    PhysicalPtr spark_plan() const { return lazy_spark_plan_.get(); }
    PhysicalPtr executed_plan() const { return lazy_executed_plan_.get(); }
    SparkPlan::BatchRDDPtr to_rdd() const { return lazy_to_rdd_.get(); }
    void assert_analyzed() const;
    void assert_supported() const;
    void assert_command_executed() const { (void)command_executed(); }
    void assert_optimized() const { (void)optimized_plan(); }
    void assert_spark_plan_prepared() const { (void)spark_plan(); }
    void assert_executed_plan_prepared() const { (void)executed_plan(); }
    static LogicalPtr normalize(const QueryExecutionSession &, const LogicalPtr &,
        catalyst::QueryPlanningTracker * = nullptr, catalyst::PlanChangeLogSettings = {});
    static PhysicalPtr create_spark_plan(const SparkPlanner &, const LogicalPtr &);
    static PhysicalPtr prepare_for_execution(const PhysicalRules &, const PhysicalPtr &,
        catalyst::PlanChangeLogSettings = {});
protected:
    virtual std::shared_ptr<const SparkPlanner> planner() const;
    virtual PhysicalRules preparations() const;
    template<class F> decltype(auto) execute_phase(const std::string &phase, F &&action) const {
        auto active = session_->activate();
        if (!active) throw UnsupportedQueryExecutionPath("session activation scope unavailable");
        return tracker_->measure_phase(phase, std::forward<F>(action));
    }
private:
    LogicalPtr eagerly_execute_commands(const LogicalPtr &) const;
    const std::shared_ptr<const QueryExecutionSession> session_;
    const LogicalPtr logical_;
    const std::shared_ptr<catalyst::QueryPlanningTracker> tracker_;
    const CommandExecutionMode mode_;
    const ShuffleCleanupMode shuffle_cleanup_mode_;
    const catalyst::PlanChangeLogSettings log_settings_;
    const int64_t id_;
    mutable std::once_flag is_lazy_analysis_once_;
    mutable bool is_lazy_analysis_ = false;
    struct NativeBatchProfile {
        std::optional<NativeBatchPreparationOptions> options;
        std::shared_ptr<const SparkPlanRDDBackend> backend;
    };
    const catalyst::LazyTry<NativeBatchProfile> lazy_native_batch_profile_;
    const catalyst::LazyTry<LogicalPtr> lazy_analyzed_, lazy_command_executed_, lazy_normalized_,
        lazy_with_cached_data_, lazy_optimized_plan_;
    const catalyst::LazyTry<PhysicalPtr> lazy_spark_plan_, lazy_executed_plan_;
    const catalyst::LazyTry<SparkPlan::BatchRDDPtr> lazy_to_rdd_;
};
} // namespace cspark::execution
