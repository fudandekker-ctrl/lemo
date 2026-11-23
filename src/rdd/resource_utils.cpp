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
// C++ adaptation of Spark 4.0.1 ResourceUtils.scala configuration and requirements.
#include "cspark/rdd/resource_utils.hpp"
#include "cspark/configuration/java_number_parsing.hpp"
#include "cspark/configuration/internal_config.hpp"
#include "cspark/configuration/spark_exception.hpp"
#include "cspark/rdd/resource_profile.hpp"
#include "cspark/configuration/tests_config.hpp"
#include "resource_arithmetic.hpp"
#include <cmath>
#include <iomanip>
#include <locale>
#include <sstream>
#include <limits>
#include <functional>
#include <set>
#include <typeinfo>
namespace cspark::resource {
namespace {
void combine(size_t &seed, size_t value) { seed ^= value + size_t(0x9e3779b9) + (seed << 6) + (seed >> 2); }
int32_t double_to_int(double value) {
    if (std::isnan(value)) return 0;
    if (value >= double(INT32_MAX)) return INT32_MAX;
    if (value <= double(INT32_MIN)) return INT32_MIN;
    return static_cast<int32_t>(value);
}
std::map<std::string, std::string> settings_for(const SparkConf &conf, const ResourceID &id) {
    const auto values = conf.get_all_with_prefix(id.conf_prefix());
    return {values.begin(), values.end()};
}
const std::string &amount_setting(const std::map<std::string, std::string> &settings, const ResourceID &id) {
    auto found = settings.find(ResourceUtils::AMOUNT);
    if (found == settings.end()) throw SparkException("You must specify an amount for " + id.resource_name);
    return found->second;
}
std::optional<std::string> optional_setting(const std::map<std::string, std::string> &settings, const std::string &key) {
    auto found = settings.find(key);
    return found == settings.end() ? std::nullopt : std::optional<std::string>(found->second);
}
std::vector<std::pair<std::string, double>> parse_amounts(const SparkConf &conf, const std::string &component) {
    const auto ids = ResourceUtils::list_resource_ids(conf, component);
    std::vector<std::pair<std::string, double>> result;
    for (const auto &id : ids) {
        const auto settings = settings_for(conf, *id);
        result.emplace_back(id->resource_name, internal::config::JavaNumberParsing::double_value(amount_setting(settings, *id)));
    }
    return result;
}
bool is_task(const std::string &component) {
    auto lower = component;
    // Non-ASCII cannot equal this ASCII token under Java equalsIgnoreCase except
    // Unicode variants of its letters; refuse that deferred case instead of misclassifying.
    for (char &ch : lower) {
        if (static_cast<unsigned char>(ch) >= 0x80) throw std::logic_error("Native Unicode component case comparison is not connected");
        if (ch >= 'A' && ch <= 'Z') ch = char(ch + ('a' - 'A'));
    }
    return lower == internal::config::SPARK_TASK_PREFIX;
}
}
std::string ResourceID::conf_prefix() const { return component_name + "." + ResourceUtils::RESOURCE_PREFIX + "." + resource_name + "."; }
std::string ResourceID::amount_conf() const { return conf_prefix() + ResourceUtils::AMOUNT; }
std::string ResourceID::discovery_script_conf() const { return conf_prefix() + ResourceUtils::DISCOVERY_SCRIPT; }
std::string ResourceID::vendor_conf() const { return conf_prefix() + ResourceUtils::VENDOR; }
bool ResourceID::equals(const ResourceID &other) const {
    return typeid(*this) == typeid(other) && component_name == other.component_name && resource_name == other.resource_name;
}
size_t ResourceID::hash_code() const {
    auto seed = std::hash<std::string>{}(component_name);combine(seed, std::hash<std::string>{}(resource_name));return seed;
}
ResourceRequest::ResourceRequest(ResourceID::Ptr resource_id, int64_t count, std::optional<std::string> script, std::optional<std::string> resource_vendor)
    : id(std::move(resource_id)), amount(count), discovery_script(std::move(script)), vendor(std::move(resource_vendor)) {
    if (!id) throw std::invalid_argument("null resource ID");
}
bool ResourceRequest::equals(const ResourceRequest &other) const {
    return typeid(*this) == typeid(other) && id->equals(*other.id) && amount == other.amount &&
        discovery_script == other.discovery_script && vendor == other.vendor;
}
size_t ResourceRequest::hash_code() const {
    auto seed = id->hash_code();combine(seed, std::hash<int64_t>{}(amount));
    combine(seed, std::hash<std::optional<std::string>>{}(discovery_script));
    combine(seed, std::hash<std::optional<std::string>>{}(vendor));return seed;
}
std::vector<ResourceID::Ptr> ResourceUtils::list_resource_ids(const SparkConf &conf, const std::string &component) {
    std::vector<ResourceID::Ptr> result;
    std::set<std::string> seen;
    const auto prefix = component + "." + RESOURCE_PREFIX + ".";
    for (const auto &setting : conf.get_all_with_prefix(prefix)) {
        auto dot = setting.first.find('.');
        if (dot == std::string::npos) throw SparkException("You must specify an amount config for resource: "
            + setting.first + " config: " + prefix + setting.first);
        auto name = setting.first.substr(0, dot);
        if (seen.insert(name).second) result.push_back(std::make_shared<ResourceID>(component, std::move(name)));
    }
    return result;
}
ResourceRequest::Ptr ResourceUtils::parse_resource_request(const SparkConf &conf, ResourceID::Ptr id) {
    if (!id) throw std::invalid_argument("null resource ID");
    const auto settings = settings_for(conf, *id);
    const auto amount = internal::config::JavaNumberParsing::integer<int32_t>(amount_setting(settings, *id));
    return std::make_shared<ResourceRequest>(std::move(id), amount,
        optional_setting(settings, DISCOVERY_SCRIPT), optional_setting(settings, VENDOR));
}
std::vector<ResourceRequest::Ptr> ResourceUtils::parse_all_resource_requests(const SparkConf &conf, const std::string &component) {
    std::vector<ResourceRequest::Ptr> result;
    const auto ids = list_resource_ids(conf, component);
    for (const auto &id : ids) result.push_back(parse_resource_request(conf, id));
    std::vector<ResourceRequest::Ptr> positive;
    for (auto &request : result) if (request->amount > 0) positive.push_back(std::move(request));
    return positive;
}
void ResourceUtils::add_task_resource_requests(const SparkConf &conf, TaskResourceRequests &requests) {
    const auto amounts = parse_amounts(conf, internal::config::SPARK_TASK_PREFIX);
    // Finish numeric parsing before touching the caller. Later request validation
    // may throw after earlier requests have been published, as in the source.
    for (const auto &entry : amounts) if (entry.second > 0) requests.resource(entry.first, entry.second);
}
std::pair<int32_t, int32_t> ResourceUtils::calculate_amount_and_parts_for_fraction(double amount) {
    int32_t parts = 1;
    if (amount <= 1) parts = double_to_int(std::floor(1.0 / amount));
    else if (std::fmod(amount, 1) != 0) throw SparkException("The resource amount " + detail::diagnostic_double(amount) + " must be either <= 1.0, or a whole number.");
    return {double_to_int(std::ceil(amount)), parts};
}
std::vector<ResourceRequirement> ResourceUtils::parse_resource_requirements(const SparkConf &conf, const std::string &component) {
    const auto amounts = parse_amounts(conf, component);
    std::vector<ResourceRequirement> result;
    for (const auto &entry : amounts) if (entry.second > 0) {
        std::pair<int32_t, int32_t> amount;
        if (is_task(component)) amount = calculate_amount_and_parts_for_fraction(entry.second);
        else if (std::fmod(entry.second, 1) != 0) throw SparkException("Only tasks support fractional resources, please check your " + component + " settings");
        else amount = {double_to_int(entry.second), 1};
        result.push_back({entry.first, amount.first, amount.second});
    }
    return result;
}
std::vector<ResourceRequirement> ResourceUtils::executor_resource_request_to_requirement(const std::vector<ExecutorResourceRequest::Ptr> &requests) {
    std::vector<ResourceRequirement> result;
    for (const auto &request : requests) {
        if (!request) throw std::invalid_argument("null executor resource request");
        const auto bits = static_cast<uint32_t>(request->amount);
        const auto amount = bits <= uint32_t(INT32_MAX) ? int32_t(bits) : -1 - int32_t(UINT32_MAX - bits);
        result.push_back({request->resource_name, amount, 1});
    }
    return result;
}
bool ResourceUtils::resources_meet_requirements(const std::map<std::string, int32_t> &free, const std::vector<ResourceRequirement> &requirements) {
    for (const auto &req : requirements) {
        const auto found = free.find(req.resource_name);
        if ((found == free.end() ? 0 : found->second) < req.amount) return false;
    }
    return true;
}
bool ResourceUtils::validate_task_cpus_large_enough(const SparkConf &, int32_t executor_cores, int32_t task_cpus) {
    if (executor_cores < task_cpus)
        throw SparkException("The number of cores per executor (=" + std::to_string(executor_cores)
            + ") has to be >= the number of cpus per task = " + std::to_string(task_cpus) + ".");
    return true;
}
void ResourceUtils::warn_on_wasted_resources(const ResourceProfile &profile, const SparkConf &conf,
    std::optional<int32_t> explicit_cores) {
    const bool cores_known = profile.is_cores_limit_known();
    auto limiting = profile.limiting_resource(conf);
    auto maximum = profile.max_tasks_per_executor(conf);
    const auto cpus = ResourceProfile::get_task_cpus_or_default_for_profile(profile, conf);
    int32_t cores;
    if (explicit_cores) cores = *explicit_cores;
    else if (cores_known) {
        const auto from_profile = profile.get_executor_cores();
        cores = from_profile ? *from_profile : conf.get(*internal::config::Package::get().executor_cores);
    } else return;
    if (!cores_known) {
        const auto based_on_cores = detail::divide_int(cores, cpus);
        const auto based_on_custom = profile.max_tasks_per_executor(conf);
        if (limiting.empty() || based_on_cores < based_on_custom) { limiting = ResourceProfile::CPUS; maximum = based_on_cores; }
    }
    const auto task_requests = profile.get_custom_task_resources();
    const auto executor_requests = profile.get_custom_executor_resources();
    if (!limiting.empty() && limiting != ResourceProfile::CPUS && detail::multiply_int(cpus, maximum) < cores) {
        const std::string message = "The configuration of cores (exec = " + std::to_string(cores)
            + " task = " + std::to_string(cpus) + ", runnable tasks = " + std::to_string(detail::divide_int(cores, cpus))
            + ") will result in wasted resources due to resource " + limiting
            + " limiting the number of runnable tasks per executor to: " + std::to_string(maximum) + ". Please adjust your configuration.";
        if (conf.get(*internal::config::Tests::get().resources_warning_testing)) throw SparkException(message);
    }
    for (const auto &entry : task_requests) {
        const auto executor_amount = executor_requests.at(entry.first)->amount;
        const auto task_amount = profile.get_scheduler_task_resource_amount(entry.first);
        const auto parts = profile.get_num_slots_per_address(entry.first, conf);
        const auto runnable = detail::divide_long(detail::multiply_long(executor_amount, parts), task_amount);
        if (maximum < runnable) {
            const std::string message = "The configuration of resource: " + entry.second->resource_name
                + " (exec = " + std::to_string(executor_amount) + ", task = " + detail::diagnostic_double(entry.second->amount)
                + "/" + std::to_string(parts) + ", runnable tasks = " + std::to_string(detail::narrow_int(runnable))
                + ") will result in wasted resources due to resource " + limiting
                + " limiting the number of runnable tasks per executor to: " + std::to_string(maximum) + ". Please adjust your configuration.";
            if (conf.get(*internal::config::Tests::get().resources_warning_testing)) throw SparkException(message);
        }
    }
}
}
