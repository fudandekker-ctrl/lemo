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
// C++ adaptation of Spark 4.0.1 ResourceProfile.scala:356-487 default profile/summary.
#include "cspark/rdd/resource_profile.hpp"
#include "cspark/rdd/rdd_base.hpp"
#include "cspark/rdd/resource_utils.hpp"
#include "cspark/rdd/executor_resource_requests.hpp"
#include "cspark/rdd/utils.hpp"
#include "cspark/configuration/internal_config.hpp"
#include "cspark/configuration/python_config.hpp"
#include "cspark/configuration/java_number_parsing.hpp"
#include <mutex>
#include <set>
namespace cspark::resource {
namespace {
struct DefaultProfileState {
    std::recursive_mutex mutex;
    ResourceProfile::Ptr profile;
    ResourceProfile::DefaultProfileExecutorResources::Ptr executor_resources;
};
DefaultProfileState &defaults() { static DefaultProfileState state; return state; }
bool starts_with(const std::optional<std::string> &text, const char *prefix) {
    return text && text->compare(0, std::char_traits<char>::length(prefix), prefix) == 0;
}
}
ResourceProfile::Ptr ResourceProfile::get_or_create_default_profile(const SparkConf &conf) {
    auto &state = defaults();
    std::lock_guard<std::recursive_mutex> lock(state.mutex);
    if (state.profile) return state.profile;
    auto task_resources = get_default_task_resources(conf);
    auto executor_resources = get_default_executor_resources(conf);
    // The executor summary is already visible in state before profile validation;
    // preserve it if construction fails, as in the original Scala module.
    auto profile = std::make_shared<ResourceProfile>(std::move(executor_resources), std::move(task_resources));
    profile->set_to_default_profile();
    state.profile = profile;
    return profile;
}
ResourceProfile::DefaultProfileExecutorResources::Ptr ResourceProfile::get_default_profile_executor_resources(const SparkConf &conf) {
    auto &state = defaults();
    {
        std::lock_guard<std::recursive_mutex> lock(state.mutex);
        if (state.executor_resources) return state.executor_resources;
    }
    get_or_create_default_profile(conf);
    std::lock_guard<std::recursive_mutex> lock(state.mutex);
    if (!state.executor_resources) throw std::logic_error("Default resource summary unavailable after profile creation");
    return state.executor_resources;
}
ResourceProfile::TaskRequests ResourceProfile::get_default_task_resources(const SparkConf &conf) {
    const auto &config = internal::config::Package::get();
    TaskResourceRequests requests;
    requests.cpus(conf.get(*config.cpus_per_task));
    ResourceUtils::add_task_resource_requests(conf, requests);
    return requests.requests();
}
ResourceProfile::ExecutorRequests ResourceProfile::get_default_executor_resources(const SparkConf &conf) {
    const auto &config = internal::config::Package::get();
    ExecutorResourceRequests requests;
    const bool is_standalone = starts_with(conf.get_option("spark.master"), "spark://");
    const bool is_local_cluster = starts_with(conf.get_option("spark.master"), "local-cluster");
    const bool standalone = is_standalone || is_local_cluster;
    std::optional<int32_t> cores;
    if (standalone) {
        if (auto raw = conf.get_option(config.executor_cores->key)) cores = internal::config::JavaNumberParsing::integer<int32_t>(*raw);
    } else cores = conf.get(*config.executor_cores);
    if (cores) requests.cores(*cores);
    const int64_t memory = standalone ? SparkContext::executor_memory_in_mb(conf) : conf.get(*config.executor_memory);
    requests.memory(std::to_string(memory));
    const auto overhead = conf.get(*config.executor_memory_overhead);
    if (overhead) requests.memory_overhead(std::to_string(*overhead));
    const auto pyspark = conf.get(*internal::config::Python::get().pyspark_executor_memory);
    if (pyspark) requests.pyspark_memory(std::to_string(*pyspark));
    const int64_t off_heap = util::Utils::executor_off_heap_memory_size_as_mb(conf);
    requests.off_heap_memory(std::to_string(off_heap));
    const auto custom = ResourceUtils::parse_all_resource_requests(conf, internal::config::SPARK_EXECUTOR_PREFIX);
    std::set<std::string> names;
    for (const auto &request : custom) {
        requests.resource(request->id->resource_name, request->amount,
            request->discovery_script.value_or(""), request->vendor.value_or(""));
        names.insert(request->id->resource_name);
    }
    ExecutorRequests custom_resources;
    for (const auto &entry : requests.requests()) if (names.count(entry.first)) custom_resources.insert(entry);
    defaults().executor_resources = std::make_shared<DefaultProfileExecutorResources>(DefaultProfileExecutorResources{
        cores, memory, off_heap, pyspark, overhead, std::move(custom_resources)});
    return requests.requests();
}
void ResourceProfile::clear_default_profile() {
    auto &state = defaults();
    std::lock_guard<std::recursive_mutex> lock(state.mutex);
    state.profile.reset();
    state.executor_resources.reset();
}
ResourceProfile::Ptr ResourceProfile::re_init_default_profile(const SparkConf &conf) {
    clear_default_profile();
    return get_or_create_default_profile(conf);
}
int32_t ResourceProfile::get_task_cpus_or_default_for_profile(const ResourceProfile &profile, const SparkConf &conf) {
    if (auto cpus = profile.get_task_cpus()) return *cpus;
    return conf.get(*internal::config::Package::get().cpus_per_task);
}
int64_t ResourceProfile::executor_off_heap_memory_size_as_mb(const SparkConf &conf, const ExecutorResourceRequest &request) {
    return util::Utils::check_off_heap_enabled(conf, request.amount);
}
}
