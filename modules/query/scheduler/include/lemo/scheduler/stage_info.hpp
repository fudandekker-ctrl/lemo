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
// C++ adaptation of Apache Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// Source: Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e, core/src/main/scala/org/apache/spark/scheduler/StageInfo.scala
#pragma once
#include "lemo/scheduler/task_location.hpp"
#include "lemo/scheduler/native_stage_input.hpp"
#include "lemo/rdd/rdd_info.hpp"
#include <unordered_map>
namespace lemo::executor { class TaskMetrics; }
namespace lemo::rdd { class ShuffleDependencyNode; }
namespace lemo::scheduler {
struct AccumulableInfo;
class Stage;
class StageInfo {
public:
    using Ptr=std::shared_ptr<StageInfo>;
    using LocalityPreferences=std::vector<std::vector<TaskLocation::Ptr>>;
    StageInfo(int32_t stage_id,int32_t attempt_id,std::string name,int32_t num_tasks,
        std::vector<storage::RDDInfo::Ptr> rdd_infos,std::vector<int32_t> parent_ids,std::string details,
        std::shared_ptr<executor::TaskMetrics> task_metrics,LocalityPreferences task_locality_preferences,
        std::optional<int32_t> shuffle_dep_id,int32_t resource_profile_id,
        bool shuffle_push_enabled=false,int32_t shuffle_merger_count=0, std::optional<FragmentOrigin> fragment = {});
    const int32_t stage_id;
    const std::string name;
    const int32_t num_tasks;
    const std::vector<storage::RDDInfo::Ptr> rdd_infos;
    const std::optional<FragmentOrigin> fragment;
    const std::vector<int32_t> parent_ids;
    const std::string details;
    const std::shared_ptr<executor::TaskMetrics> task_metrics;
    const LocalityPreferences task_locality_preferences;
    const std::optional<int32_t> shuffle_dep_id;
    const int32_t resource_profile_id;
    bool is_shuffle_push_enabled;
    int32_t shuffle_merger_count;
    std::optional<int64_t> submission_time,completion_time;
    std::optional<std::string> failure_reason;
    std::unordered_map<int64_t,std::shared_ptr<AccumulableInfo>> accumulables;
    void stage_failed(std::string reason);
    int32_t attempt_number() const { return attempt_id_; }
    std::string get_status_string() const;
    void set_shuffle_merger_count(int32_t mergers) { shuffle_merger_count=mergers; }
    void set_push_based_shuffle_enabled(bool enabled) { is_shuffle_push_enabled=enabled; }
    static Ptr from_stage(const Stage &,int32_t attempt_id,std::optional<int32_t> num_tasks,
        std::shared_ptr<executor::TaskMetrics>,LocalityPreferences,int32_t resource_profile_id);
private:
    friend class Stage;
    static Ptr from_stage_impl(const Stage &, int32_t, std::optional<int32_t>,
        std::shared_ptr<executor::TaskMetrics>, LocalityPreferences, int32_t,
        const std::shared_ptr<const rdd::ShuffleDependencyNode> &, std::optional<int32_t> native_shuffle_id = {});
    const int32_t attempt_id_;
};
}
