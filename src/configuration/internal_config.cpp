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
// C++ adaptation of fixed Spark internal/config/package.scala and Python.scala declarations.
#include "cspark/configuration/internal_config.hpp"
#include "cspark/configuration/python_config.hpp"
#include "cspark/configuration/tests_config.hpp"
#include "cspark/configuration/config_builder.hpp"
#include <exception>
#include <memory>
#include <utility>
namespace cspark::internal::config {
using network::util::ByteUnit;
Package::Package()
    : executor_cores(ConfigBuilder::create("spark.executor.cores")->version("1.0.0").int_conf().create_with_default(1)),
      executor_memory(ConfigBuilder::create("spark.executor.memory")
          ->doc("Amount of memory to use per executor process, in MiB unless otherwise specified.")
          .version("0.7.0").bytes_conf(ByteUnit::MiB).create_with_default_string("1g")),
      executor_memory_overhead(ConfigBuilder::create("spark.executor.memoryOverhead")
          ->doc("The amount of non-heap memory to be allocated per executor, in MiB unless otherwise specified.")
          .version("2.3.0").bytes_conf(ByteUnit::MiB).create_optional()),
      memory_offheap_enabled(ConfigBuilder::create("spark.memory.offHeap.enabled")
          ->doc("If true, Spark will attempt to use off-heap memory for certain operations. If off-heap memory use is enabled, then spark.memory.offHeap.size must be positive.")
          .version("1.6.0").with_alternative("spark.unsafe.offHeap").boolean_conf().create_with_default(false)),
      memory_offheap_size(ConfigBuilder::create("spark.memory.offHeap.size")
          ->doc("The absolute amount of memory which can be used for off-heap allocation,  in bytes unless otherwise specified. This setting has no impact on heap memory usage, so if your executors' total memory consumption must fit within some hard limit then be sure to shrink your JVM heap size accordingly. This must be set to a positive value when spark.memory.offHeap.enabled=true.")
          .version("1.6.0").bytes_conf(ByteUnit::BYTE)
          .check_value([](int64_t value) { return value >= 0; }, "The off-heap memory size must not be negative").create_with_default(int64_t(0))),
      cpus_per_task(ConfigBuilder::create("spark.task.cpus")->version("0.5.0").int_conf().create_with_default(1)),
      dyn_allocation_enabled(ConfigBuilder::create("spark.dynamicAllocation.enabled")->version("1.2.0").boolean_conf().create_with_default(false)),
      dyn_allocation_testing(ConfigBuilder::create("spark.dynamicAllocation.testing")->version("1.2.0").boolean_conf().create_with_default(false)),
      listener_bus_event_queue_capacity(ConfigBuilder::create("spark.scheduler.listenerbus.eventqueue.capacity")
        ->doc("The default capacity for event queues; a per-queue capacity overrides it.")
        .version("2.3.0").int_conf().check_value([](int32_t value) { return value>0; }, "The capacity of listener bus event queue must be positive")
        .create_with_default(10000)),
      listener_bus_exit_timeout(ConfigBuilder::create("spark.scheduler.listenerbus.exitTimeout")
        ->doc("Time to wait for the dispatch thread to exit after poison admission; zero waits indefinitely.")
        .version("4.0.0").time_conf(util::TimeUnit::MILLISECONDS)
        .check_value([](int64_t value) { return value>=0; }, "Listener bus exit timeout must be non-negative duration")
        .create_with_default(int64_t(0))),
      listener_bus_metrics_max_listener_classes_timed(ConfigBuilder::create("spark.scheduler.listenerbus.metrics.maxListenerClassesTimed")
        ->internal().doc("The number of listeners that have timers to track the elapsed time ofprocessing events. If 0 is set, disables this feature. If -1 is set,it sets no limit to the number.")
        .version("2.3.0").int_conf().check_value([](int32_t value) { return value >= -1; }, "The number of listeners should be larger than -1.")
        .create_with_default(128)),
      listener_bus_log_slow_event_enabled(ConfigBuilder::create("spark.scheduler.listenerbus.logSlowEvent")
        ->internal().doc("When enabled, log the event that takes too much time to process. This helps us discover the event types that cause performance bottlenecks. The time threshold is controlled by spark.scheduler.listenerbus.logSlowEvent.threshold.")
        .version("3.0.0").boolean_conf().create_with_default(true)),
      listener_bus_log_slow_event_time_threshold(ConfigBuilder::create("spark.scheduler.listenerbus.logSlowEvent.threshold")
        ->internal().doc("The time threshold of whether a event is considered to be taking too much time to process. Log the event if spark.scheduler.listenerbus.logSlowEvent is true.")
        .version("3.0.0").time_conf(util::TimeUnit::NANOSECONDS).create_with_default_string("1s")),
      executor_id(ConfigBuilder::create("spark.executor.id")->version("1.2.0").string_conf().create_optional()),
      metrics_namespace(ConfigBuilder::create("spark.metrics.namespace")->version("2.1.0").string_conf().create_optional()),
      metrics_conf(ConfigBuilder::create("spark.metrics.conf")->version("0.8.0").string_conf().create_optional()) {}
const Package &Package::get() {
    // Capture a failed module initialization permanently: registered earlier
    // fields must not be constructed/registered again on a C++ static retry.
    static const auto state = [] {
        using State = std::pair<std::unique_ptr<Package>, std::exception_ptr>;
        try { return State{std::unique_ptr<Package>(new Package()), std::exception_ptr{}}; }
        catch (...) { return State{nullptr, std::current_exception()}; }
    }();
    if (state.second) std::rethrow_exception(state.second);
    return *state.first;
}
Python::Python()
    : pyspark_executor_memory(ConfigBuilder::create("spark.executor.pyspark.memory")
        ->version("2.4.0").bytes_conf(ByteUnit::MiB).create_optional()) {}
const Python &Python::get() {
    static const auto state = [] {
        using State = std::pair<std::unique_ptr<Python>, std::exception_ptr>;
        try { return State{std::unique_ptr<Python>(new Python()), std::exception_ptr{}}; }
        catch (...) { return State{nullptr, std::current_exception()}; }
    }();
    if (state.second) std::rethrow_exception(state.second);
    return *state.first;
}
Tests::Tests()
    : resources_warning_testing(ConfigBuilder::create("spark.resources.warnings.testing")
        ->version("3.1.0").boolean_conf().create_with_default(false)),
      resource_profile_manager_testing(ConfigBuilder::create("spark.testing.resourceProfileManager")
        ->version("3.1.0").boolean_conf().create_with_default(false)) {}
const Tests &Tests::get() {
    static const auto state = [] {
        using State = std::pair<std::unique_ptr<Tests>, std::exception_ptr>;
        try { return State{std::unique_ptr<Tests>(new Tests()), std::exception_ptr{}}; }
        catch (...) { return State{nullptr, std::current_exception()}; }
    }();
    if (state.second) std::rethrow_exception(state.second);
    return *state.first;
}
}
