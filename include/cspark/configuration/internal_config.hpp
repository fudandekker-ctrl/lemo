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
// C++ representation of Spark 4.0.1 internal/config/package.scala's singleton module.
// Declarations required by the resource and listener-metrics consumers are migrated.
#pragma once
#include "cspark/configuration/config_entry.hpp"
namespace cspark::internal::config {
inline constexpr const char *LISTENER_BUS_EVENT_QUEUE_PREFIX = "spark.scheduler.listenerbus.eventqueue";
inline constexpr const char *SPARK_DRIVER_PREFIX = "spark.driver";
inline constexpr const char *SPARK_EXECUTOR_PREFIX = "spark.executor";
inline constexpr const char *SPARK_TASK_PREFIX = "spark.task";
class Package {
public:
    static const Package &get();
    Package(const Package &) = delete;
    Package &operator=(const Package &) = delete;
    const std::shared_ptr<ConfigEntry<int32_t>> executor_cores;
    const std::shared_ptr<ConfigEntry<int64_t>> executor_memory;
    const std::shared_ptr<OptionalConfigEntry<int64_t>> executor_memory_overhead;
    const std::shared_ptr<ConfigEntry<bool>> memory_offheap_enabled;
    const std::shared_ptr<ConfigEntry<int64_t>> memory_offheap_size;
    const std::shared_ptr<ConfigEntry<int32_t>> cpus_per_task;
    const std::shared_ptr<ConfigEntry<bool>> dyn_allocation_enabled, dyn_allocation_testing;
    const std::shared_ptr<ConfigEntry<int32_t>> listener_bus_event_queue_capacity;
    const std::shared_ptr<ConfigEntry<int64_t>> listener_bus_exit_timeout;
    const std::shared_ptr<ConfigEntry<int32_t>> listener_bus_metrics_max_listener_classes_timed;
    const std::shared_ptr<ConfigEntry<bool>> listener_bus_log_slow_event_enabled;
    const std::shared_ptr<ConfigEntry<int64_t>> listener_bus_log_slow_event_time_threshold;
    const std::shared_ptr<OptionalConfigEntry<std::string>> executor_id, metrics_namespace, metrics_conf;
private:
    Package();
};
}
