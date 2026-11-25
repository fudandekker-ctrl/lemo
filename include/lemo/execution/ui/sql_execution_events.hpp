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
// SQLExecution.scala / SQLListener.scala, Spark 4.0.1 fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/rdd/spark_listener.hpp"
#include <optional>
#include <string>
namespace lemo::execution::ui {
// Native event payloads own bounded diagnostic values, never a planning view,
// callback, future, selected output, or an exception retaining a planning graph.
class SparkListenerSQLExecutionStart final : public scheduler::SparkListenerEvent {
public:
    int64_t execution_id = 0;
    std::optional<int64_t> root_execution_id;
    int64_t query_execution_id = 0;
    std::string description, details, physical_plan_description;
    int64_t time = 0;
    std::optional<std::string> job_group_id;
};
class SparkListenerSQLExecutionEnd final : public scheduler::SparkListenerEvent {
public:
    int64_t execution_id = 0;
    int64_t query_execution_id = 0;
    int64_t time = 0, duration = 0;
    std::optional<std::string> error_message;
    std::optional<std::string> execution_name;
};
} // namespace lemo::execution::ui
