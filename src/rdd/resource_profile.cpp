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
// Sources: core/src/main/scala/org/apache/spark/resource/{ResourceProfile,ExecutorResourceRequest,TaskResourceRequest}.scala.
#include "cspark/rdd/resource_profile.hpp"
#include "cspark/rdd/utils.hpp"
#include "cspark/rdd/shuffle_services.hpp"
#include "cspark/rdd/resource_utils.hpp"
#include "cspark/configuration/internal_config.hpp"
#include "cspark/configuration/spark_exception.hpp"
#include "resource_arithmetic.hpp"
#include <atomic>
#include <cmath>
#include <functional>
#include <limits>
#include <stdexcept>
#include <typeinfo>
namespace cspark::resource {
namespace {
void combine(size_t &seed, size_t value) {
    seed ^= value + size_t(0x9e3779b9) + (seed << 6) + (seed >> 2);
}
int32_t signed_int(uint32_t value) {
    return value <= uint32_t(INT32_MAX) ? int32_t(value) : -1 - int32_t(UINT32_MAX - value);
}
int32_t double_to_int(double value) {
    // JVM narrowing conversion: NaN -> 0, saturation at the int bounds,
    // otherwise truncation toward zero. Avoid an out-of-range native cast.
    if (std::isnan(value)) return 0;
    if (value >= double(INT32_MAX)) return INT32_MAX;
    if (value <= double(INT32_MIN)) return INT32_MIN;
    return static_cast<int32_t>(value);
}
int32_t new_profile_id() {
    static std::atomic<uint32_t> next{0};
    return signed_int(next.fetch_add(1, std::memory_order_relaxed));
}
int32_t validated_profile_id(const ResourceProfile::ExecutorRequests &executors,
    const ResourceProfile::TaskRequests &tasks, bool validate_amounts) {
    for (const auto &[name, request] : executors) {
        (void)name;
        if (!request) throw std::invalid_argument("ResourceProfile has a null executor request");
    }
    for (const auto &[name, request] : tasks) {
        (void)name;
        if (!request) throw std::invalid_argument("ResourceProfile has a null task request");
        if (validate_amounts && !(request->amount <= 0.5 || std::fmod(request->amount, 1.0) == 0.0))
            throw std::invalid_argument("The task resource amount must be either <= 0.5, or a whole number");
    }
    return new_profile_id();
}
template<class M> bool requests_equal(const M &a, const M &b) {
    if (a.size() != b.size()) return false;
    auto left = a.begin(), right = b.begin();
    for (; left != a.end(); ++left, ++right) {
        if (left->first != right->first || !left->second->equals(*right->second)) return false;
    }
    return true;
}
template<class M> size_t requests_hash(const M &requests) {
    size_t seed = 0;
    for (const auto &[name, request] : requests) {
        combine(seed, std::hash<std::string>{}(name));
        combine(seed, request->hash_code());
    }
    return seed;
}
}
ExecutorResourceRequest::ExecutorResourceRequest(std::string name, int64_t count,
    std::string script, std::string resource_vendor)
    : resource_name(std::move(name)), amount(count), discovery_script(std::move(script)), vendor(std::move(resource_vendor)) {}
bool ExecutorResourceRequest::equals(const ExecutorResourceRequest &other) const {
    return typeid(*this) == typeid(other) && resource_name == other.resource_name && amount == other.amount &&
        discovery_script == other.discovery_script && vendor == other.vendor;
}
size_t ExecutorResourceRequest::hash_code() const {
    size_t seed = std::hash<std::string>{}(resource_name);
    combine(seed, std::hash<int64_t>{}(amount));
    combine(seed, std::hash<std::string>{}(discovery_script));
    combine(seed, std::hash<std::string>{}(vendor));
    return seed;
}
TaskResourceRequest::TaskResourceRequest(std::string name, double count)
    : resource_name(std::move(name)), amount(count) {
    if (!(amount <= 1.0 || std::fmod(amount, 1.0) == 0.0))
        throw std::invalid_argument("The resource amount must be either <= 1.0, or a whole number");
}
bool TaskResourceRequest::equals(const TaskResourceRequest &other) const {
    return typeid(*this) == typeid(other) && resource_name == other.resource_name && amount == other.amount;
}
size_t TaskResourceRequest::hash_code() const {
    size_t seed = std::hash<std::string>{}(resource_name);
    combine(seed, std::hash<double>{}(amount));
    return seed;
}
ResourceProfile::ResourceProfile(ExecutorRequests executors, TaskRequests tasks)
    : ResourceProfile(std::move(executors), std::move(tasks), ProfileValidation::Regular) {}
ResourceProfile::ResourceProfile(ExecutorRequests executors, TaskRequests tasks, ProfileValidation validation)
    : executor_resources(std::move(executors)), task_resources(std::move(tasks)),
      id_(validated_profile_id(executor_resources, task_resources, validation == ProfileValidation::Regular)) {}
bool ResourceProfile::resources_equal(const ResourceProfile &other) const {
    return typeid(*this) == typeid(other) && requests_equal(executor_resources, other.executor_resources) &&
        requests_equal(task_resources, other.task_resources);
}
bool ResourceProfile::equals(const ResourceProfile &other) const {
    return id_ == other.id_ && resources_equal(other);
}
size_t ResourceProfile::hash_code() const {
    size_t seed = requests_hash(task_resources);
    combine(seed, requests_hash(executor_resources));
    return seed;
}
std::optional<int32_t> ResourceProfile::get_executor_cores() const {
    auto it = executor_resources.find(CORES);
    return it == executor_resources.end() ? std::nullopt : std::optional<int32_t>(signed_int(uint32_t(it->second->amount)));
}
std::optional<int32_t> ResourceProfile::get_task_cpus() const {
    auto it = task_resources.find(CPUS);
    return it == task_resources.end() ? std::nullopt : std::optional<int32_t>(double_to_int(it->second->amount));
}
std::optional<int64_t> ResourceProfile::get_pyspark_memory() const {
    auto it = executor_resources.find(PYSPARK_MEM);
    return it == executor_resources.end() ? std::nullopt : std::optional<int64_t>(it->second->amount);
}
std::optional<int64_t> ResourceProfile::get_executor_memory() const {
    auto it = executor_resources.find(MEMORY);
    return it == executor_resources.end() ? std::nullopt : std::optional<int64_t>(it->second->amount);
}
ResourceProfile::TaskRequests ResourceProfile::get_custom_task_resources() const {
    auto result = task_resources;
    result.erase(CPUS);
    return result;
}
ResourceProfile::ExecutorRequests ResourceProfile::get_custom_executor_resources() const {
    auto result = executor_resources;
    for (const auto *name : {CORES, MEMORY, OVERHEAD_MEM, PYSPARK_MEM, OFFHEAP_MEM}) result.erase(name);
    return result;
}
int32_t ResourceProfile::get_scheduler_task_resource_amount(const std::string &name) const {
    auto it = task_resources.find(name);
    if (it == task_resources.end())
        throw SparkException("Resource " + name + " doesn't exist in profile id: " + std::to_string(id_));
    return it->second->amount < 1.0 ? 1 : double_to_int(it->second->amount);
}
int32_t ResourceProfile::get_num_slots_per_address(const std::string &name, const SparkConf &conf) const {
    bool ready;
    { std::lock_guard<std::recursive_mutex> lock(resource_mutex_); ready = bool(executor_resource_slots_per_addr_); }
    if (!ready) calculate_tasks_and_limiting_resource(conf);
    std::lock_guard<std::recursive_mutex> lock(resource_mutex_);
    auto found = executor_resource_slots_per_addr_->find(name);
    if (found == executor_resource_slots_per_addr_->end())
        throw SparkException("Resource " + name + " doesn't exist in profile id: " + std::to_string(id_));
    return found->second;
}
int32_t ResourceProfile::max_tasks_per_executor(const SparkConf &conf) const {
    { std::lock_guard<std::recursive_mutex> lock(resource_mutex_); if (max_tasks_per_executor_) return *max_tasks_per_executor_; }
    calculate_tasks_and_limiting_resource(conf);
    std::lock_guard<std::recursive_mutex> lock(resource_mutex_);
    return max_tasks_per_executor_.value();
}
bool ResourceProfile::is_cores_limit_known() const {
    std::lock_guard<std::recursive_mutex> lock(resource_mutex_);
    return cores_limit_known_;
}
std::string ResourceProfile::limiting_resource(const SparkConf &conf) const {
    { std::lock_guard<std::recursive_mutex> lock(resource_mutex_); if (limiting_resource_) return *limiting_resource_; }
    calculate_tasks_and_limiting_resource(conf);
    std::lock_guard<std::recursive_mutex> lock(resource_mutex_);
    return limiting_resource_.value();
}
bool ResourceProfile::should_check_executor_cores(const SparkConf &conf) const {
    auto master = conf.get_option("spark.master");
    if (conf.contains(internal::config::Package::get().executor_cores->key)) return true;
    if (!master) return false;
    auto lower = *master;
    for (char &ch : lower) if (ch >= 'A' && ch <= 'Z') ch = char(ch + ('a' - 'A'));
    return lower == "yarn" || master->compare(0, 3, "k8s") == 0;
}
void ResourceProfile::calculate_tasks_and_limiting_resource(const SparkConf &conf) const {
    std::lock_guard<std::recursive_mutex> lock(resource_mutex_);
    const bool check_cores = should_check_executor_cores(conf);
    int32_t task_limit = -1;
    std::string limiting;
    if (check_cores) {
        const auto &config = internal::config::Package::get();
        auto task_cpus = get_task_cpus();
        const int32_t cpus = task_cpus ? *task_cpus : conf.get(*config.cpus_per_task);
        if (cpus <= 0) throw std::invalid_argument("CPUs per task configuration has to be > 0");
        auto executor_cores = get_executor_cores();
        const int32_t cores = executor_cores ? *executor_cores : conf.get(*config.executor_cores);
        cores_limit_known_ = true;
        ResourceUtils::validate_task_cpus_large_enough(conf, cores, cpus);
        task_limit = detail::divide_int(cores, cpus);
        limiting = CPUS;
    }
    std::map<std::string, int32_t> parts{{CORES, 1}};
    auto tasks_to_check = get_custom_task_resources();
    const auto executors_to_check = get_custom_executor_resources();
    for (const auto &entry : executors_to_check) {
        const auto found = task_resources.find(entry.first);
        const double requested = found == task_resources.end() ? 0 : found->second->amount;
        parts[entry.first] = 1;
        if (requested > 0) {
            if (requested > entry.second->amount)
                throw SparkException("The executor resource: " + entry.first + ", amount: " + std::to_string(entry.second->amount)
                    + " needs to be >= the task resource request amount of " + detail::diagnostic_double(requested));
            const auto amount = ResourceUtils::calculate_amount_and_parts_for_fraction(requested);
            parts[entry.first] = amount.second;
            const auto count = detail::narrow_int(detail::divide_long(detail::multiply_long(entry.second->amount, amount.second), amount.first));
            if (task_limit == -1 || count < task_limit) { limiting = entry.first; task_limit = count; }
            tasks_to_check.erase(entry.first);
        }
    }
    if (!tasks_to_check.empty()) {
        std::string names;
        for (const auto &entry : tasks_to_check) { if (!names.empty()) names += ","; names += entry.first; }
        throw SparkException("No executor resource configs were specified for the following task configs: " + names);
    }
    executor_resource_slots_per_addr_ = std::move(parts);
    max_tasks_per_executor_ = task_limit == -1 ? 1 : task_limit;
    limiting_resource_ = std::move(limiting);
    if (check_cores) ResourceUtils::warn_on_wasted_resources(*this, conf);
}
ResourceProfile::ExecutorRequests TaskResourceProfile::get_custom_executor_resources() const {
    if (!SparkEnv::get()) return ResourceProfile::get_custom_executor_resources();
    const auto environment = SparkEnv::get();
    if (!environment) throw std::logic_error("SparkEnv cleared during TaskResourceProfile configuration lookup");
    const auto &conf = environment->conf();
    if (!util::Utils::is_dynamic_allocation_enabled(conf))
        return get_or_create_default_profile(conf)->get_custom_executor_resources();
    return ResourceProfile::get_custom_executor_resources();
}
}
