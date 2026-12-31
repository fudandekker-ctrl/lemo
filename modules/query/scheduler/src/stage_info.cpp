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
#include "lemo/scheduler/stage_info.hpp"
#include "lemo/scheduler/stage.hpp"
#include "lemo/scheduler/shuffle_map_stage.hpp"
#include <chrono>
#include <stdexcept>
namespace lemo::scheduler {
StageInfo::StageInfo(int32_t stage_id,int32_t attempt_id,std::string name,int32_t num_tasks,
    std::vector<storage::RDDInfo::Ptr> rdd_infos,std::vector<int32_t> parent_ids,std::string details,
    std::shared_ptr<executor::TaskMetrics> task_metrics,LocalityPreferences task_locality_preferences,
    std::optional<int32_t> shuffle_dep_id,int32_t resource_profile_id,bool shuffle_push_enabled,
    int32_t shuffle_merger_count, std::optional<FragmentOrigin> fragment)
    : stage_id(stage_id),name(std::move(name)),num_tasks(num_tasks),rdd_infos(std::move(rdd_infos)),
      fragment(fragment),parent_ids(std::move(parent_ids)),details(std::move(details)),task_metrics(std::move(task_metrics)),
      task_locality_preferences(std::move(task_locality_preferences)),shuffle_dep_id(shuffle_dep_id),
      resource_profile_id(resource_profile_id),is_shuffle_push_enabled(shuffle_push_enabled),
      shuffle_merger_count(shuffle_merger_count),attempt_id_(attempt_id) {}
void StageInfo::stage_failed(std::string reason) {
    failure_reason=std::move(reason);
    completion_time=std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
std::string StageInfo::get_status_string() const {
    if (completion_time) return failure_reason?"failed":"succeeded";
    return "running";
}
StageInfo::Ptr StageInfo::from_stage(const Stage &stage, int32_t attempt, std::optional<int32_t> tasks,
    std::shared_ptr<executor::TaskMetrics> metrics, LocalityPreferences preferences, int32_t profile) {
    // The private construction path just checked the input in Stage. Public
    // observations may follow a metrics callback that invalidated the binding.
    if (const auto *input = stage.native_input()) input->domain()->validate_binding();
    const auto *map = dynamic_cast<const ShuffleMapStage *>(&stage);
    return from_stage_impl(stage, attempt, tasks, std::move(metrics), std::move(preferences), profile,
        map && !stage.native_input() ? map->shuffle_dep() : std::shared_ptr<const rdd::ShuffleDependencyNode>{},
        map && stage.native_input() ? std::optional<int32_t>(map->shuffle_id()) : std::nullopt);
}
StageInfo::Ptr StageInfo::from_stage_impl(const Stage &stage, int32_t attempt, std::optional<int32_t> tasks,
    std::shared_ptr<executor::TaskMetrics> metrics, LocalityPreferences preferences, int32_t profile,
    const std::shared_ptr<const rdd::ShuffleDependencyNode> &dependency, std::optional<int32_t> native_shuffle_id) {
    std::vector<storage::RDDInfo::Ptr> infos;
    std::optional<FragmentOrigin> fragment;
    if (const auto *input = stage.native_input()) {
        if (profile != input->provenance().profile_id || (tasks && (*tasks < 0 || *tasks > stage.num_tasks)))
            throw std::invalid_argument("Native StageInfo metadata differs from bound Stage");
        const auto &origin = input->provenance().origin;
        if (const auto *rdd = std::get_if<RddOrigin>(&origin)) {
            for (const auto &info : rdd->rdd_infos) infos.push_back(std::make_shared<storage::RDDInfo>(*info));
        } else {
            fragment = std::get<FragmentOrigin>(origin);
        }
    } else {
        std::vector<storage::RDDInfo::Ptr> ancestors;
        for (const auto &ancestor : stage.rdd()->get_narrow_ancestors()) ancestors.push_back(storage::RDDInfo::from_rdd(*ancestor));
        infos.push_back(storage::RDDInfo::from_rdd(*stage.rdd()));
        infos.insert(infos.end(), ancestors.begin(), ancestors.end());
    }
    const auto shuffle_id = dependency ? std::optional<int32_t>(dependency->shuffle_id()) : native_shuffle_id;
    std::vector<int32_t> parent_ids;
    for (const auto &parent : stage.parents) {
        if (!parent) throw std::invalid_argument("Stage has null parent");
        parent_ids.push_back(parent->id);
    }
    return std::make_shared<StageInfo>(stage.id, attempt, stage.name, tasks ? *tasks : stage.num_tasks,
        std::move(infos), std::move(parent_ids), stage.details, std::move(metrics), std::move(preferences), shuffle_id, profile, false, 0, fragment);
}
}
