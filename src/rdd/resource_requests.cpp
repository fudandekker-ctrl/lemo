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
// C++ adaptation of Spark 4.0.1 TaskResourceRequests.scala and ExecutorResourceRequests.scala.
#include "cspark/rdd/task_resource_requests.hpp"
#include "cspark/rdd/executor_resource_requests.hpp"
#include "cspark/rdd/resource_profile.hpp"
#include "cspark/configuration/java_utils.hpp"
#include <mutex>
#include <stdexcept>
#include <utility>
namespace cspark::resource {
TaskResourceRequests::Requests TaskResourceRequests::requests() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return task_resources_;
}
TaskResourceRequests &TaskResourceRequests::cpus(int32_t amount) {
    return resource(ResourceProfile::CPUS, amount);
}
TaskResourceRequests &TaskResourceRequests::resource(std::string name, double amount) {
    return add_request(std::make_shared<TaskResourceRequest>(std::move(name), amount));
}
TaskResourceRequests &TaskResourceRequests::add_request(TaskResourceRequest::Ptr request) {
    if (!request) throw std::invalid_argument("null task resource request");
    std::unique_lock<std::shared_mutex> lock(mutex_);
    task_resources_.insert_or_assign(request->resource_name, request);
    return *this;
}
ExecutorResourceRequests::Requests ExecutorResourceRequests::requests() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return executor_resources_;
}
ExecutorResourceRequests &ExecutorResourceRequests::memory(const std::string &amount) {
    return resource(ResourceProfile::MEMORY, network::util::JavaUtils::byte_string_as_mb(amount));
}
ExecutorResourceRequests &ExecutorResourceRequests::off_heap_memory(const std::string &amount) {
    return resource(ResourceProfile::OFFHEAP_MEM, network::util::JavaUtils::byte_string_as_mb(amount));
}
ExecutorResourceRequests &ExecutorResourceRequests::memory_overhead(const std::string &amount) {
    return resource(ResourceProfile::OVERHEAD_MEM, network::util::JavaUtils::byte_string_as_mb(amount));
}
ExecutorResourceRequests &ExecutorResourceRequests::pyspark_memory(const std::string &amount) {
    return resource(ResourceProfile::PYSPARK_MEM, network::util::JavaUtils::byte_string_as_mb(amount));
}
ExecutorResourceRequests &ExecutorResourceRequests::cores(int32_t amount) {
    return resource(ResourceProfile::CORES, amount);
}
ExecutorResourceRequests &ExecutorResourceRequests::resource(std::string name, int64_t amount,
    std::string discovery_script, std::string vendor) {
    auto request = std::make_shared<ExecutorResourceRequest>(std::move(name), amount,
        std::move(discovery_script), std::move(vendor));
    std::unique_lock<std::shared_mutex> lock(mutex_);
    executor_resources_.insert_or_assign(request->resource_name, std::move(request));
    return *this;
}
}
