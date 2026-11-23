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
// Source: core/src/main/scala/org/apache/spark/resource/ResourceProfile.scala.
#pragma once
#include <cstddef>
#include "cspark/rdd/executor_resource_request.hpp"
#include "cspark/rdd/task_resource_request.hpp"
#include <map>
#include <optional>
#include <mutex>
#include <utility>
namespace cspark { class SparkConf; }
namespace cspark::resource {
class ResourceProfile {
public:
    using Ptr = std::shared_ptr<ResourceProfile>;
    using ExecutorRequests = std::map<std::string, ExecutorResourceRequest::Ptr>;
    using TaskRequests = std::map<std::string, TaskResourceRequest::Ptr>;
    struct DefaultProfileExecutorResources {
        using Ptr = std::shared_ptr<const DefaultProfileExecutorResources>;
        const std::optional<int32_t> cores;
        const int64_t executor_memory_mib, memory_off_heap_mib;
        const std::optional<int64_t> pyspark_memory_mib, memory_overhead_mib;
        const ExecutorRequests custom_resources;
    };
    static Ptr get_or_create_default_profile(const SparkConf &);
    static DefaultProfileExecutorResources::Ptr get_default_profile_executor_resources(const SparkConf &);
    // Source test reset; clears the two caches, never rewinds the ID allocator.
    static void clear_default_profile();
    static Ptr re_init_default_profile(const SparkConf &);
    static int32_t get_task_cpus_or_default_for_profile(const ResourceProfile &, const SparkConf &);
    static int64_t executor_off_heap_memory_size_as_mb(const SparkConf &, const ExecutorResourceRequest &);
    ResourceProfile(ExecutorRequests, TaskRequests);
    virtual ~ResourceProfile() = default;
    ResourceProfile(const ResourceProfile &) = delete;
    ResourceProfile &operator=(const ResourceProfile &) = delete;
    const ExecutorRequests executor_resources;
    const TaskRequests task_resources;
    int32_t id() const { return id_; }
    // Source internal history reconstruction and test-only default marker.
    void set_resource_profile_id(int32_t value) { id_ = value; }
    void set_to_default_profile() { id_ = DEFAULT_RESOURCE_PROFILE_ID; }
    virtual bool equals(const ResourceProfile &) const;
    bool resources_equal(const ResourceProfile &) const;
    virtual size_t hash_code() const;
    std::optional<int32_t> get_executor_cores() const;
    std::optional<int32_t> get_task_cpus() const;
    std::optional<int64_t> get_pyspark_memory() const;
    std::optional<int64_t> get_executor_memory() const;
    TaskRequests get_custom_task_resources() const;
    virtual ExecutorRequests get_custom_executor_resources() const;
    int32_t get_scheduler_task_resource_amount(const std::string &) const;
    int32_t get_num_slots_per_address(const std::string &, const SparkConf &) const;
    int32_t max_tasks_per_executor(const SparkConf &) const;
    bool is_cores_limit_known() const;
    std::string limiting_resource(const SparkConf &) const;
    inline static constexpr const char *CPUS = "cpus";
    inline static constexpr const char *CORES = "cores";
    inline static constexpr const char *MEMORY = "memory";
    inline static constexpr const char *OFFHEAP_MEM = "offHeap";
    inline static constexpr const char *OVERHEAD_MEM = "memoryOverhead";
    inline static constexpr const char *PYSPARK_MEM = "pyspark.memory";
    inline static constexpr int32_t UNKNOWN_RESOURCE_PROFILE_ID = -1;
    inline static constexpr int32_t DEFAULT_RESOURCE_PROFILE_ID = 0;
protected:
    // Scala dispatches validate() from its base constructor. C++ cannot do so:
    // the source TaskResourceProfile selects its empty validation explicitly.
    enum class ProfileValidation { Regular, TaskOnly };
    ResourceProfile(ExecutorRequests, TaskRequests, ProfileValidation);
private:
    static TaskRequests get_default_task_resources(const SparkConf &);
    static ExecutorRequests get_default_executor_resources(const SparkConf &);
    bool should_check_executor_cores(const SparkConf &) const;
    void calculate_tasks_and_limiting_resource(const SparkConf &) const;
    mutable std::recursive_mutex resource_mutex_;
    mutable std::optional<std::map<std::string, int32_t>> executor_resource_slots_per_addr_;
    mutable std::optional<std::string> limiting_resource_;
    mutable std::optional<int32_t> max_tasks_per_executor_;
    mutable bool cores_limit_known_ = false;
    int32_t id_;
};
class TaskResourceProfile : public ResourceProfile {
public:
    explicit TaskResourceProfile(TaskRequests requests)
        : ResourceProfile({}, std::move(requests), ProfileValidation::TaskOnly) {}
    ExecutorRequests get_custom_executor_resources() const override;
};
}
