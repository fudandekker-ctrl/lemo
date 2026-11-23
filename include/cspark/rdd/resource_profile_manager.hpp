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
// C++ adaptation of Spark 4.0.1 ResourceProfileManager.scala at 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "cspark/rdd/resource_profile.hpp"
#include "cspark/rdd/live_listener_bus.hpp"
#include "cspark/configuration/spark_conf.hpp"
#include <shared_mutex>
#include <unordered_map>
namespace cspark::resource {
class ResourceProfileManager {
public:
    ResourceProfileManager(std::shared_ptr<SparkConf>, std::shared_ptr<scheduler::LiveListenerBus>,
        const internal::config::SystemProvider &system_properties = internal::config::SystemProvider{});
    virtual ~ResourceProfileManager() = default;
    ResourceProfileManager(const ResourceProfileManager &) = delete;
    ResourceProfileManager &operator=(const ResourceProfileManager &) = delete;
    ResourceProfile::Ptr default_resource_profile() const;
    bool is_supported(const ResourceProfile &) const;
    bool can_be_scheduled(int32_t task_profile_id, int32_t executor_profile_id) const;
    virtual void add_resource_profile(const ResourceProfile::Ptr &);
    ResourceProfile::Ptr resource_profile_from_id(int32_t) const;
    ResourceProfile::Ptr get_equivalent_profile(const ResourceProfile &) const;
protected:
    // Native counterpart of an upstream Mockito mock bypassing construction.
    // Only an overriding test double may use this; ordinary methods still refuse.
    struct UninitializedForTest {};
    explicit ResourceProfileManager(UninitializedForTest) {}
private:
    class ReadLock;
    void require_initialized() const;
    std::shared_ptr<SparkConf> spark_conf_;
    std::shared_ptr<scheduler::LiveListenerBus> listener_bus_;
    mutable std::shared_mutex profile_mutex_;
    std::unordered_map<int32_t, ResourceProfile::Ptr> profiles_;
    bool dynamic_enabled_ = false;
    std::optional<std::string> master_;
    bool is_yarn_ = false, is_k8s_ = false, is_standalone_or_local_cluster_ = false;
    bool not_running_unit_tests_ = true, test_exception_thrown_ = false;
    ResourceProfile::Ptr default_profile_;
};
}
