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
#include <filesystem>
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
        auto metrics = datasources::BasicWriteJobStatsTracker::metrics(*context);
        metrics_.emplace(catalyst::qualify_native(metric::SQLMetricMapLease::acquire(metrics)));
    }
    return metrics_->get().get();
}
std::unique_ptr<datasources::BasicWriteJobStatsTracker> DataWritingCommand::basic_write_job_stats_tracker(
        QueryExecutionSession::Ptr session, std::shared_ptr<const datasources::WriteFileStatsSource> files) const {
    return std::make_unique<datasources::BasicWriteJobStatsTracker>(std::move(files), metrics(session));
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
void DataWritingCommand::assert_empty_root_path(const std::string &path, sql::SaveMode mode,
        const CommandRootPathInspector &files) {
    if (mode != sql::SaveMode::ErrorIfExists || sql::internal::SQLConf::get()->allow_non_empty_location_in_ctas()) return;
    if (files.exists(path) && files.is_directory(path) && files.has_children(path))
        throw catalyst::AnalysisException("_LEGACY_ERROR_TEMP_1241", "", {
            {"tablePath", path}, {"config", "spark.sql.legacy.allowNonEmptyLocationInCTAS"}}, {},
            "CREATE TABLE AS SELECT cannot use a non-empty location: " + path);
}
namespace {
std::filesystem::path local_root_path(const std::string &path) {
    if (path.rfind("file://", 0) == 0) {
        const auto native = path.substr(7);
        if (native.empty() || native[0] != '/' || native.find_first_of("%?#") != std::string::npos)
            throw std::invalid_argument("local command root requires a decoded local absolute file URI");
        return native;
    }
    if (path.find("://") != std::string::npos) throw std::invalid_argument("command root requires its actual remote filesystem inspector");
    return path;
}
}
bool LocalCommandRootPathInspector::exists(const std::string &path) const { return std::filesystem::exists(local_root_path(path)); }
bool LocalCommandRootPathInspector::is_directory(const std::string &path) const { return std::filesystem::is_directory(local_root_path(path)); }
bool LocalCommandRootPathInspector::has_children(const std::string &path) const {
    return std::filesystem::directory_iterator(local_root_path(path)) != std::filesystem::directory_iterator{};
}
} // namespace lemo::execution::command
