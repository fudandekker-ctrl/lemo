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
// C++ adaptation of Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Source: core/src/main/scala/org/apache/spark/scheduler/ShuffleMapStage.scala.
#pragma once
#include "cspark/scheduler/stage.hpp"
#include "cspark/rdd/map_output_tracker.hpp"
#include "cspark/rdd/shuffle_dependency.hpp"
namespace cspark { class DAGScheduler; class NativeJobExecution; }
namespace cspark::test { class SchedulerStageProbe; }
namespace cspark::scheduler {
class ActiveJob;
class DAGScheduler;
class ShuffleMapStage : public Stage {
public:
    ShuffleMapStage(int32_t, std::shared_ptr<rdd::RDDNode>, int32_t num_tasks,
        std::vector<Ptr> parents, int32_t first_job_id, util::CallSite,
        std::shared_ptr<const rdd::ShuffleDependencyNode>, std::shared_ptr<MapOutputTrackerMaster>, int32_t resource_profile_id);
    ShuffleMapStage(int32_t, std::shared_ptr<const NativeStageInput>, std::vector<Ptr> parents,
        int32_t first_job_id, int32_t source_shuffle_id, std::shared_ptr<const NativeStageOutputAvailability>);
    const std::shared_ptr<const rdd::ShuffleDependencyNode> &shuffle_dep() const;
    int32_t shuffle_id() const;
    std::unordered_set<int32_t> pending_partitions;
    std::vector<std::shared_ptr<ActiveJob>> map_stage_jobs() const { return map_stage_jobs_; }
    int32_t num_available_outputs() const;
    bool is_available() const { return num_available_outputs() == num_partitions; }
    std::vector<int32_t> find_missing_partitions() const override;
    std::string to_string() const { return "ShuffleMapStage " + std::to_string(id); }
private:
    friend class DAGScheduler;
    friend class cspark::DAGScheduler;
    friend class cspark::NativeJobExecution;
    friend class cspark::test::SchedulerStageProbe;
    void add_active_job(std::shared_ptr<ActiveJob>);
    void remove_active_job(const std::shared_ptr<ActiveJob> &);
    struct RDDOutputs {
        std::shared_ptr<const rdd::ShuffleDependencyNode> dependency;
        std::shared_ptr<MapOutputTrackerMaster> tracker;
    };
    struct NativeOutputs {
        int32_t shuffle_id;
        std::shared_ptr<const NativeStageOutputAvailability> availability;
    };
    const std::variant<RDDOutputs, NativeOutputs> outputs_;
    std::vector<std::shared_ptr<ActiveJob>> map_stage_jobs_;
};
}
