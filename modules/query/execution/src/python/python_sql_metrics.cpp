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
// Spark 4.0.1 PythonSQLMetrics.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/python/python_sql_metrics.hpp"
#include "lemo/execution/query_execution.hpp"
namespace lemo::execution::python {
const PythonSQLMetrics::Descriptions &PythonSQLMetrics::python_size_metrics_desc() {
    static const Descriptions result{{"pythonDataSent", "data sent to Python workers"},
        {"pythonDataReceived", "data returned from Python workers"}};
    return result;
}
const PythonSQLMetrics::Descriptions &PythonSQLMetrics::python_timing_metrics_desc() {
    static const Descriptions result{{"pythonBootTime", "time to start Python workers"},
        {"pythonInitTime", "time to initialize Python workers"}, {"pythonTotalTime", "time to run Python workers"}};
    return result;
}
const PythonSQLMetrics::Descriptions &PythonSQLMetrics::python_other_metrics_desc() {
    static const Descriptions result{{"pythonNumRowsReceived", "number of output rows"}};
    return result;
}
PythonSQLMetrics::PreparedPythonMetrics PythonSQLMetrics::prepare_python_metrics(PlanningOwnerAccess &access) {
    return prepare_python_metrics(access, QueryExecutionSession::active_session());
}
PythonSQLMetrics::PreparedPythonMetrics PythonSQLMetrics::prepare_python_metrics(PlanningOwnerAccess &access,
        PlanningBorrow<const QueryExecutionSession> session) {
    if (!session) throw std::logic_error("PythonSQLMetrics construction requires its actual Session");
    auto context = session->spark_context();
    if (!context) throw std::logic_error("PythonSQLMetrics construction requires the actual SparkContext");
    metric::SQLMetricMap metrics;
    for (const auto &item : python_size_metrics_desc()) metrics.emplace(item.first, metric::SQLMetrics::create_size_metric(*context, item.second));
    for (const auto &item : python_timing_metrics_desc()) metrics.emplace(item.first, metric::SQLMetrics::create_timing_metric(*context, item.second));
    for (const auto &item : python_other_metrics_desc()) metrics.emplace(item.first, metric::SQLMetrics::create_metric(*context, item.second));
    return {access.member(session), catalyst::qualify_native(metric::SQLMetricMapLease::acquire(metrics))};
}
} // namespace lemo::execution::python
