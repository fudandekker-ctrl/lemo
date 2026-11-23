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
// C++ adaptation of Spark 4.0.1 ResourceProfileManager.scala:40-178.
#include "cspark/rdd/resource_profile_manager.hpp"
#include "cspark/rdd/utils.hpp"
#include "cspark/configuration/tests_config.hpp"
#include "cspark/configuration/internal_config.hpp"
#include "cspark/configuration/spark_exception.hpp"
#include <mutex>
namespace cspark::resource {
namespace {
bool starts_with(const std::optional<std::string> &text, const char *prefix) {
    return text && text->compare(0, std::char_traits<char>::length(prefix), prefix) == 0;
}
}
namespace {
// Read recursion is observable through virtual request equality callbacks.
// Entries exist only for the lifetime of stack-bound guards, never as profile state.
thread_local std::unordered_map<const ResourceProfileManager *, size_t> read_depths;
}
class ResourceProfileManager::ReadLock {
public:
    explicit ReadLock(const ResourceProfileManager &owner) : owner_(&owner) {
        auto position = read_depths.try_emplace(owner_, 0).first;
        if (!position->second) {
            try { lock_ = std::shared_lock<std::shared_mutex>(owner.profile_mutex_); }
            catch (...) { read_depths.erase(position);throw; }
        }
        ++position->second;
    }
    ~ReadLock() {
        auto position = read_depths.find(owner_);
        if (!--position->second) read_depths.erase(position);
    }
    ReadLock(const ReadLock &) = delete;
    ReadLock &operator=(const ReadLock &) = delete;
private:
    const ResourceProfileManager *owner_;
    std::shared_lock<std::shared_mutex> lock_;
};
ResourceProfileManager::ResourceProfileManager(std::shared_ptr<SparkConf> conf,
    std::shared_ptr<scheduler::LiveListenerBus> bus, const internal::config::SystemProvider &system_properties)
    : spark_conf_(std::move(conf)), listener_bus_(std::move(bus)) {
    if (!spark_conf_ || !listener_bus_) throw std::invalid_argument("ResourceProfileManager requires original configuration and listener bus");
    dynamic_enabled_ = util::Utils::is_dynamic_allocation_enabled(*spark_conf_);
    master_ = spark_conf_->get_option("spark.master");
    is_yarn_ = master_ && *master_ == "yarn";
    is_k8s_ = starts_with(master_, "k8s://");
    is_standalone_or_local_cluster_ = starts_with(master_, "spark://") || starts_with(master_, "local-cluster");
    not_running_unit_tests_ = !util::Utils::is_testing(system_properties);
    test_exception_thrown_ = spark_conf_->get(*internal::config::Tests::get().resource_profile_manager_testing);
    default_profile_ = ResourceProfile::get_or_create_default_profile(*spark_conf_);
    add_resource_profile(default_profile_);
}
void ResourceProfileManager::require_initialized() const {
    if (!spark_conf_ || !listener_bus_) throw std::logic_error("ResourceProfileManager test double has no initialized native state");
}
ResourceProfile::Ptr ResourceProfileManager::default_resource_profile() const {
    require_initialized();
    return default_profile_;
}
bool ResourceProfileManager::is_supported(const ResourceProfile &profile) const {
    require_initialized();
    const bool enforce = not_running_unit_tests_ || test_exception_thrown_;
    if (dynamic_cast<const TaskResourceProfile *>(&profile) && !dynamic_enabled_) {
        if (enforce && !(is_standalone_or_local_cluster_ || is_yarn_ || is_k8s_))
            throw SparkException("TaskResourceProfiles are only supported for Standalone, Yarn and Kubernetes cluster for now when dynamic allocation is disabled.");
    } else {
        const bool non_default = profile.id() != ResourceProfile::DEFAULT_RESOURCE_PROFILE_ID;
        if (enforce && non_default && (!(is_yarn_ || is_k8s_ || is_standalone_or_local_cluster_) || !dynamic_enabled_))
            throw SparkException("ResourceProfiles are only supported on YARN and Kubernetes and Standalone with dynamic allocation enabled.");
        if (is_standalone_or_local_cluster_ && dynamic_enabled_ && !profile.get_executor_cores() &&
            !spark_conf_->get_option(internal::config::Package::get().executor_cores->key)) {
            // Source warning-only diagnostic; the native logging bridge is still pending.
        }
    }
    return true;
}
bool ResourceProfileManager::can_be_scheduled(int32_t task_id, int32_t executor_id) const {
    require_initialized();
    {
        ReadLock lock(*this);
        if (!profiles_.count(task_id) || !profiles_.count(executor_id))
            throw std::invalid_argument("Tasks and executors must have valid resource profile id");
    }
    const auto task = resource_profile_from_id(task_id);
    // The source code accepts any registered executor ID here, not only ID 0.
    return task_id == executor_id || (!dynamic_enabled_ && dynamic_cast<TaskResourceProfile *>(task.get()));
}
void ResourceProfileManager::add_resource_profile(const ResourceProfile::Ptr &profile) {
    require_initialized();
    if (!profile) throw std::invalid_argument("null resource profile");
    is_supported(*profile);
    bool inserted = false;
    {
        std::unique_lock<std::shared_mutex> lock(profile_mutex_);
        if (!profiles_.count(profile->id())) inserted = profiles_.emplace(profile->id(), profile).second;
    }
    if (inserted) {
        profile->limiting_resource(*spark_conf_);
        listener_bus_->post(std::make_shared<scheduler::SparkListenerResourceProfileAdded>(profile));
    }
}
ResourceProfile::Ptr ResourceProfileManager::resource_profile_from_id(int32_t id) const {
    require_initialized();
    ReadLock lock(*this);
    auto found = profiles_.find(id);
    if (found == profiles_.end()) throw SparkException("ResourceProfileId " + std::to_string(id) + " not found!");
    return found->second;
}
ResourceProfile::Ptr ResourceProfileManager::get_equivalent_profile(const ResourceProfile &profile) const {
    require_initialized();
    ReadLock lock(*this);
    for (const auto &entry : profiles_) if (entry.second->resources_equal(profile)) return entry.second;
    return {};
}
}
