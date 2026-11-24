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
// Source: core/src/main/scala/org/apache/spark/scheduler/ResultStage.scala.
#pragma once
#include "cspark/scheduler/stage.hpp"
#include "cspark/rdd/iterator.hpp"
#include <any>
#include <functional>
namespace cspark { class DAGScheduler; class NativeJobExecution; }
namespace cspark::test { class SchedulerStageProbe; }
namespace cspark::scheduler {
class ActiveJob;
class DAGScheduler;
class ResultStage : public Stage {
public:
    // Opaque native Task result/iterator lease; no row codec or local kernel.
    using Function = std::function<std::any(TaskContext &, std::shared_ptr<IteratorNode>)>;
    ResultStage(int32_t, std::shared_ptr<rdd::RDDNode>, Function, std::vector<int32_t> partitions,
        std::vector<Ptr> parents, int32_t first_job_id, util::CallSite, int32_t resource_profile_id);
    ResultStage(int32_t, std::shared_ptr<const NativeStageInput>, std::vector<int32_t> execution_partitions,
        std::vector<Ptr> parents, int32_t first_job_id);
    const Function &func() const;
    const std::vector<int32_t> partitions;
    std::shared_ptr<ActiveJob> active_job() const { return active_job_; }
    std::vector<int32_t> find_missing_partitions() const override;
    std::string to_string() const { return "ResultStage " + std::to_string(id); }
private:
    // Native package-visibility adaptation: production graph writes belong to
    // the source DAGScheduler, enabled with registration/cleanup as one batch.
    friend class DAGScheduler;
    friend class cspark::DAGScheduler;
    friend class cspark::NativeJobExecution;
    friend class cspark::test::SchedulerStageProbe;
    void set_active_job(std::shared_ptr<ActiveJob> job) { active_job_ = std::move(job); }
    void remove_active_job() { active_job_.reset(); }
    const Function func_;
    std::shared_ptr<ActiveJob> active_job_;
};
}
