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
// C++ adaptation of Spark 4.0.1 ResourceUtils.scala:41-128,133-242 (configuration/requirements only).
#pragma once
#include "cspark/configuration/spark_conf.hpp"
#include "cspark/rdd/task_resource_requests.hpp"
#include "cspark/rdd/executor_resource_request.hpp"
#include <map>
#include <optional>
#include <vector>
namespace cspark::resource {
class ResourceProfile;
class ResourceID {
public:
    using Ptr = std::shared_ptr<const ResourceID>;
    ResourceID(std::string component, std::string resource)
        : component_name(std::move(component)), resource_name(std::move(resource)) {}
    virtual ~ResourceID() = default;
    const std::string component_name, resource_name;
    std::string conf_prefix() const;
    std::string amount_conf() const;
    std::string discovery_script_conf() const;
    std::string vendor_conf() const;
    virtual bool equals(const ResourceID &) const;
    virtual size_t hash_code() const;
};
class ResourceRequest {
public:
    using Ptr = std::shared_ptr<const ResourceRequest>;
    ResourceRequest(ResourceID::Ptr, int64_t amount, std::optional<std::string> script, std::optional<std::string> vendor);
    virtual ~ResourceRequest() = default;
    const ResourceID::Ptr id;
    const int64_t amount;
    const std::optional<std::string> discovery_script, vendor;
    virtual bool equals(const ResourceRequest &) const;
    virtual size_t hash_code() const;
};
struct ResourceRequirement {
    const std::string resource_name;
    const int32_t amount;
    const int32_t num_parts = 1;
    bool operator==(const ResourceRequirement &other) const {
        return resource_name == other.resource_name && amount == other.amount && num_parts == other.num_parts;
    }
};
class ResourceUtils {
public:
    static std::vector<ResourceID::Ptr> list_resource_ids(const SparkConf &, const std::string &component);
    static ResourceRequest::Ptr parse_resource_request(const SparkConf &, ResourceID::Ptr);
    static std::vector<ResourceRequest::Ptr> parse_all_resource_requests(const SparkConf &, const std::string &component);
    static void add_task_resource_requests(const SparkConf &, TaskResourceRequests &);
    static std::pair<int32_t, int32_t> calculate_amount_and_parts_for_fraction(double);
    static std::vector<ResourceRequirement> parse_resource_requirements(const SparkConf &, const std::string &component);
    static std::vector<ResourceRequirement> executor_resource_request_to_requirement(const std::vector<ExecutorResourceRequest::Ptr> &);
    static bool validate_task_cpus_large_enough(const SparkConf &, int32_t executor_cores, int32_t task_cpus);
    static void warn_on_wasted_resources(const ResourceProfile &, const SparkConf &, std::optional<int32_t> executor_cores = {});
    static bool resources_meet_requirements(const std::map<std::string, int32_t> &, const std::vector<ResourceRequirement> &);
    inline static constexpr const char *AMOUNT = "amount", *DISCOVERY_SCRIPT = "discoveryScript", *VENDOR = "vendor";
    inline static constexpr const char *RESOURCE_PREFIX = "resource", *GPU = "gpu", *FPGA = "fpga";
};
}
