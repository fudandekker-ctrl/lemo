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
// Spark 4.0.1 DataWritingCommand.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/collected_plan_result.hpp"
#include "lemo/execution/metric/sql_metrics.hpp"
#include "lemo/execution/datasources/basic_write_job_stats_tracker.hpp"
#include "lemo/execution/command/command_root_path.hpp"
#include "lemo/sql/save_mode.hpp"
namespace lemo::execution::command {
class DataWritingCommand : public catalyst::CTEInChildren<catalyst::UnaryCommand> {
    using Base = catalyst::CTEInChildren<catalyst::UnaryCommand>;
public:
    // Source abstract query/final child share one field. Native fixed unary
    // arity stores that field once; the inherited child accessor is nonvirtual.
    catalyst::LogicalPlan::Ptr query() const { return child(); }
    virtual std::vector<std::string> output_column_names() const = 0;
    Attributes output_columns() const { return logical_plan_output_with_names(query(), output_column_names()); }
    virtual metric::SQLMetricMap metrics(QueryExecutionSession::Ptr) const;
    std::unique_ptr<datasources::BasicWriteJobStatsTracker> basic_write_job_stats_tracker(
        QueryExecutionSession::Ptr, std::shared_ptr<const datasources::WriteFileStatsSource>) const;
    virtual CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr, SparkPlan::Ptr child) const = 0;
    static Attributes logical_plan_output_with_names(catalyst::LogicalPlan::Ptr, const std::vector<std::string> &);
    static void propogate_metrics(QueryExecutionSession::Ptr, const DataWritingCommand &, const metric::SQLMetricMap &);
    static void assert_empty_root_path(const std::string &, sql::SaveMode, const CommandRootPathInspector &);
protected:
    using Base::Base;
private:
    mutable std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>> metrics_;
    mutable std::recursive_mutex metrics_mutex_;
};
} // namespace lemo::execution::command
