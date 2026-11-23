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
// Spark 4.0.1 SparkListenerEvent.scala and SparkListener.scala:293-296,304-587.
#pragma once
#include "cspark/rdd/resource_profile.hpp"
namespace cspark::scheduler {
class SparkListenerEvent {
public:
    using Ptr = std::shared_ptr<const SparkListenerEvent>;
    virtual ~SparkListenerEvent() = default;
    virtual bool log_event() const { return true; }
};
class SparkListenerResourceProfileAdded : public SparkListenerEvent {
public:
    explicit SparkListenerResourceProfileAdded(resource::ResourceProfile::Ptr profile)
        : resource_profile(std::move(profile)) {}
    const resource::ResourceProfile::Ptr resource_profile;
};
// Complete source callback shape; forward declarations are not payload support.
class SparkListenerApplicationEnd;
class SparkListenerApplicationStart;
class SparkListenerBlockManagerAdded;
class SparkListenerBlockManagerRemoved;
class SparkListenerBlockUpdated;
class SparkListenerEnvironmentUpdate;
class SparkListenerExecutorAdded;
class SparkListenerExecutorBlacklisted;
class SparkListenerExecutorBlacklistedForStage;
class SparkListenerExecutorExcluded;
class SparkListenerExecutorExcludedForStage;
class SparkListenerExecutorMetricsUpdate;
class SparkListenerExecutorRemoved;
class SparkListenerExecutorUnblacklisted;
class SparkListenerExecutorUnexcluded;
class SparkListenerJobEnd;
class SparkListenerJobStart;
class SparkListenerNodeBlacklisted;
class SparkListenerNodeBlacklistedForStage;
class SparkListenerNodeExcluded;
class SparkListenerNodeExcludedForStage;
class SparkListenerNodeUnblacklisted;
class SparkListenerNodeUnexcluded;
class SparkListenerSpeculativeTaskSubmitted;
class SparkListenerStageCompleted;
class SparkListenerStageExecutorMetrics;
class SparkListenerStageSubmitted;
class SparkListenerTaskEnd;
class SparkListenerTaskGettingResult;
class SparkListenerTaskStart;
class SparkListenerUnpersistRDD;
class SparkListenerUnschedulableTaskSetAdded;
class SparkListenerUnschedulableTaskSetRemoved;
class SparkListenerInterface {
public:
    virtual ~SparkListenerInterface() = default;
    virtual bool equals(const SparkListenerInterface &other) const { return this == &other; }
    virtual void on_stage_completed(const SparkListenerStageCompleted &) = 0;
    virtual void on_stage_submitted(const SparkListenerStageSubmitted &) = 0;
    virtual void on_task_start(const SparkListenerTaskStart &) = 0;
    virtual void on_task_getting_result(const SparkListenerTaskGettingResult &) = 0;
    virtual void on_task_end(const SparkListenerTaskEnd &) = 0;
    virtual void on_job_start(const SparkListenerJobStart &) = 0;
    virtual void on_job_end(const SparkListenerJobEnd &) = 0;
    virtual void on_environment_update(const SparkListenerEnvironmentUpdate &) = 0;
    virtual void on_block_manager_added(const SparkListenerBlockManagerAdded &) = 0;
    virtual void on_block_manager_removed(const SparkListenerBlockManagerRemoved &) = 0;
    virtual void on_unpersist_rdd(const SparkListenerUnpersistRDD &) = 0;
    virtual void on_application_start(const SparkListenerApplicationStart &) = 0;
    virtual void on_application_end(const SparkListenerApplicationEnd &) = 0;
    virtual void on_executor_metrics_update(const SparkListenerExecutorMetricsUpdate &) = 0;
    virtual void on_stage_executor_metrics(const SparkListenerStageExecutorMetrics &) = 0;
    virtual void on_executor_added(const SparkListenerExecutorAdded &) = 0;
    virtual void on_executor_removed(const SparkListenerExecutorRemoved &) = 0;
    virtual void on_executor_blacklisted(const SparkListenerExecutorBlacklisted &) = 0;
    virtual void on_executor_excluded(const SparkListenerExecutorExcluded &) = 0;
    virtual void on_executor_blacklisted_for_stage(const SparkListenerExecutorBlacklistedForStage &) = 0;
    virtual void on_executor_excluded_for_stage(const SparkListenerExecutorExcludedForStage &) = 0;
    virtual void on_node_blacklisted_for_stage(const SparkListenerNodeBlacklistedForStage &) = 0;
    virtual void on_node_excluded_for_stage(const SparkListenerNodeExcludedForStage &) = 0;
    virtual void on_executor_unblacklisted(const SparkListenerExecutorUnblacklisted &) = 0;
    virtual void on_executor_unexcluded(const SparkListenerExecutorUnexcluded &) = 0;
    virtual void on_node_blacklisted(const SparkListenerNodeBlacklisted &) = 0;
    virtual void on_node_excluded(const SparkListenerNodeExcluded &) = 0;
    virtual void on_node_unblacklisted(const SparkListenerNodeUnblacklisted &) = 0;
    virtual void on_node_unexcluded(const SparkListenerNodeUnexcluded &) = 0;
    virtual void on_unschedulable_task_set_added(const SparkListenerUnschedulableTaskSetAdded &) = 0;
    virtual void on_unschedulable_task_set_removed(const SparkListenerUnschedulableTaskSetRemoved &) = 0;
    virtual void on_block_updated(const SparkListenerBlockUpdated &) = 0;
    virtual void on_speculative_task_submitted(const SparkListenerSpeculativeTaskSubmitted &) = 0;
    virtual void on_other_event(const SparkListenerEvent &) = 0;
    virtual void on_resource_profile_added(const SparkListenerResourceProfileAdded &) = 0;
};
class SparkListener : public SparkListenerInterface {
public:
    ~SparkListener() override = 0;
    void on_stage_completed(const SparkListenerStageCompleted &) override { }
    void on_stage_submitted(const SparkListenerStageSubmitted &) override { }
    void on_task_start(const SparkListenerTaskStart &) override { }
    void on_task_getting_result(const SparkListenerTaskGettingResult &) override { }
    void on_task_end(const SparkListenerTaskEnd &) override { }
    void on_job_start(const SparkListenerJobStart &) override { }
    void on_job_end(const SparkListenerJobEnd &) override { }
    void on_environment_update(const SparkListenerEnvironmentUpdate &) override { }
    void on_block_manager_added(const SparkListenerBlockManagerAdded &) override { }
    void on_block_manager_removed(const SparkListenerBlockManagerRemoved &) override { }
    void on_unpersist_rdd(const SparkListenerUnpersistRDD &) override { }
    void on_application_start(const SparkListenerApplicationStart &) override { }
    void on_application_end(const SparkListenerApplicationEnd &) override { }
    void on_executor_metrics_update(const SparkListenerExecutorMetricsUpdate &) override { }
    void on_stage_executor_metrics(const SparkListenerStageExecutorMetrics &) override { }
    void on_executor_added(const SparkListenerExecutorAdded &) override { }
    void on_executor_removed(const SparkListenerExecutorRemoved &) override { }
    void on_executor_blacklisted(const SparkListenerExecutorBlacklisted &) override { }
    void on_executor_excluded(const SparkListenerExecutorExcluded &) override { }
    void on_executor_blacklisted_for_stage(const SparkListenerExecutorBlacklistedForStage &) override { }
    void on_executor_excluded_for_stage(const SparkListenerExecutorExcludedForStage &) override { }
    void on_node_blacklisted_for_stage(const SparkListenerNodeBlacklistedForStage &) override { }
    void on_node_excluded_for_stage(const SparkListenerNodeExcludedForStage &) override { }
    void on_executor_unblacklisted(const SparkListenerExecutorUnblacklisted &) override { }
    void on_executor_unexcluded(const SparkListenerExecutorUnexcluded &) override { }
    void on_node_blacklisted(const SparkListenerNodeBlacklisted &) override { }
    void on_node_excluded(const SparkListenerNodeExcluded &) override { }
    void on_node_unblacklisted(const SparkListenerNodeUnblacklisted &) override { }
    void on_node_unexcluded(const SparkListenerNodeUnexcluded &) override { }
    void on_unschedulable_task_set_added(const SparkListenerUnschedulableTaskSetAdded &) override { }
    void on_unschedulable_task_set_removed(const SparkListenerUnschedulableTaskSetRemoved &) override { }
    void on_block_updated(const SparkListenerBlockUpdated &) override { }
    void on_speculative_task_submitted(const SparkListenerSpeculativeTaskSubmitted &) override { }
    void on_other_event(const SparkListenerEvent &) override { }
    void on_resource_profile_added(const SparkListenerResourceProfileAdded &) override { }
};
inline SparkListener::~SparkListener() = default;

}
