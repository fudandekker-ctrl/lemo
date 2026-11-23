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
// Source: core/src/main/scala/org/apache/spark/scheduler/ActiveJob.scala.
#pragma once
#include "cspark/scheduler/stage.hpp"
#include "cspark/scheduler/job_listener.hpp"
namespace cspark { class JobArtifactSet; }
namespace cspark::scheduler {
class ActiveJob {
public:
    using Ptr = std::shared_ptr<ActiveJob>;
    ActiveJob(int32_t job_id, Stage::Ptr final_stage, util::CallSite,
        std::shared_ptr<JobListener>, std::shared_ptr<JobArtifactSet>, std::shared_ptr<LocalProperties>);
    const int32_t job_id;
    const Stage::Ptr final_stage;
    const util::CallSite call_site;
    const std::shared_ptr<JobListener> listener;
    const std::shared_ptr<JobArtifactSet> artifacts;
    const std::shared_ptr<LocalProperties> properties;
    const int32_t num_partitions;
    std::vector<bool> finished;
    int32_t num_finished = 0;
};
}
