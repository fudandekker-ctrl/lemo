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
#include "lemo/execution/command/data_writing_command.hpp"
#include "lemo/execution/sql_execution.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
namespace lemo::execution::command {
DataWritingCommand::Attributes DataWritingCommand::logical_plan_output_with_names(catalyst::LogicalPlan::Ptr query,
        const std::vector<std::string> &names) {
    if (!query) throw std::invalid_argument("DataWritingCommand requires its actual query");
    const auto attributes = query->output();
    if (attributes.size() != names.size())
        throw catalyst::CatalystInternalError("The length of provided names doesn't match the length of output attributes.", query->origin());
    Attributes result; result.reserve(attributes.size());
    for (size_t i = 0; i < attributes.size(); ++i) result.push_back(attributes[i]->with_name(names[i]));
    return result;
}
metric::SQLMetricMap DataWritingCommand::metrics(QueryExecutionSession::Ptr session) const {
    std::lock_guard<std::recursive_mutex> lock(metrics_mutex_);
    if (!metrics_) {
        if (!session) throw std::invalid_argument("write metrics require their actual Session");
        auto context = session->spark_context();
        if (!context) throw UnsupportedQueryExecutionPath("write metrics require actual SparkContext");
        using metric::SQLMetrics;
        metric::SQLMetricMap metrics{
            {"numFiles", SQLMetrics::create_metric(*context, "number of written files")},
            {"numOutputBytes", SQLMetrics::create_size_metric(*context, "written output")},
            {"numOutputRows", SQLMetrics::create_metric(*context, "number of output rows")},
            {"numParts", SQLMetrics::create_metric(*context, "number of dynamic part")},
            {"taskCommitTime", SQLMetrics::create_timing_metric(*context, "task commit time")},
            {"jobCommitTime", SQLMetrics::create_timing_metric(*context, "job commit time")}};
        metrics_.emplace(catalyst::qualify_native(metric::SQLMetricMapLease::acquire(metrics)));
    }
    return metrics_->get().get();
}
void DataWritingCommand::propogate_metrics(QueryExecutionSession::Ptr session, const DataWritingCommand &command,
        const metric::SQLMetricMap &metrics) {
    if (!session) throw std::invalid_argument("write metric propagation requires actual Session");
    for (const auto &entry : command.metrics(session)) {
        const auto destination = metrics.at(entry.first);
        if (!entry.second || !destination) throw std::invalid_argument("write metric propagation received null metric");
        destination->set(entry.second->value());
    }
    const auto context = session->spark_context();
    if (!context) throw UnsupportedQueryExecutionPath("write metric propagation requires actual SparkContext");
    metric::SQLMetrics::post_driver_metric_updates(*context, context->get_local_property(SQLExecution::EXECUTION_ID_KEY), metrics);
}
} // namespace lemo::execution::command
