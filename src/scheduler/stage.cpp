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
// Source: core/src/main/scala/org/apache/spark/scheduler/{Stage,ResultStage,ShuffleMapStage,ActiveJob}.scala.
#include "cspark/scheduler/result_stage.hpp"
#include "cspark/scheduler/shuffle_map_stage.hpp"
#include "cspark/scheduler/active_job.hpp"
#include "cspark/rdd/task_metrics.hpp"
#include <algorithm>
#include <limits>
#include <numeric>
namespace cspark::scheduler {
namespace {
int32_t count(size_t value) {
    if (value > size_t(std::numeric_limits<int32_t>::max())) throw std::overflow_error("Stage array exceeds source Int domain");
    return static_cast<int32_t>(value);
}
int32_t partitions(const std::shared_ptr<rdd::RDDNode> &node) {
    if (!node) throw std::invalid_argument("Stage has null RDD");
    return node->get_num_partitions();
}
int32_t job_partitions(const Stage::Ptr &stage) {
    if (auto result = std::dynamic_pointer_cast<ResultStage>(stage)) return count(result->partitions.size());
    if (auto map = std::dynamic_pointer_cast<ShuffleMapStage>(stage)) return map->num_partitions;
    throw std::invalid_argument("ActiveJob final stage is neither result nor shuffle map");
}
}
Stage::Stage(int32_t id, std::shared_ptr<rdd::RDDNode> rdd, int32_t num_tasks,
    std::vector<Ptr> parents, int32_t first_job_id, util::CallSite site, int32_t profile,
    std::shared_ptr<const rdd::ShuffleDependencyNode> constructing_shuffle_dependency)
    : id(id), rdd(std::move(rdd)), num_tasks(num_tasks), parents(std::move(parents)), first_job_id(first_job_id),
      call_site(std::move(site)), resource_profile_id(profile), num_partitions(partitions(this->rdd)),
      name(call_site.short_form), details(call_site.long_form) {
    latest_info_ = StageInfo::from_stage_impl(*this, next_attempt_id_, {}, {}, {}, profile, constructing_shuffle_dependency);
}
void Stage::make_new_stage_attempt(int32_t compute, StageInfo::LocalityPreferences preferences) {
    auto metrics = std::make_shared<executor::TaskMetrics>();
    metrics->register_with_context(*rdd->context());
    latest_info_ = StageInfo::from_stage(*this, next_attempt_id_, compute, std::move(metrics), std::move(preferences), resource_profile_id);
    const auto next = uint32_t(next_attempt_id_) + uint32_t(1);
    next_attempt_id_ = next <= uint32_t(std::numeric_limits<int32_t>::max()) ? int32_t(next) : int32_t(int64_t(next) - (int64_t(1) << 32));
}
void Stage::increase_attempt_id_on_first_skip() { if (next_attempt_id_ == 0) next_attempt_id_ = 1; }
bool Stage::is_indeterminate() const { return rdd->output_deterministic_level() == rdd::DeterministicLevel::INDETERMINATE; }
ResultStage::ResultStage(int32_t id, std::shared_ptr<rdd::RDDNode> rdd, Function func, std::vector<int32_t> parts,
    std::vector<Ptr> parents, int32_t first_job_id, util::CallSite site, int32_t profile)
    : Stage(id, std::move(rdd), count(parts.size()), std::move(parents), first_job_id, std::move(site), profile),
      func(std::move(func)), partitions(std::move(parts)) {}
std::vector<int32_t> ResultStage::find_missing_partitions() const {
    if (!active_job_) throw std::logic_error("ResultStage has no active job");
    std::vector<int32_t> result;
    for (int32_t i = 0; i < active_job_->num_partitions; ++i) if (!active_job_->finished.at(i)) result.push_back(i);
    return result;
}
ShuffleMapStage::ShuffleMapStage(int32_t id, std::shared_ptr<rdd::RDDNode> rdd, int32_t tasks,
    std::vector<Ptr> parents, int32_t first_job_id, util::CallSite site,
    std::shared_ptr<const rdd::ShuffleDependencyNode> dependency, std::shared_ptr<MapOutputTrackerMaster> tracker, int32_t profile)
    : Stage(id, std::move(rdd), tasks, std::move(parents), first_job_id, std::move(site), profile, dependency),
      shuffle_dep(std::move(dependency)), tracker_(std::move(tracker)) {}
void ShuffleMapStage::add_active_job(std::shared_ptr<ActiveJob> job) { map_stage_jobs_.insert(map_stage_jobs_.begin(), std::move(job)); }
void ShuffleMapStage::remove_active_job(const std::shared_ptr<ActiveJob> &job) {
    map_stage_jobs_.erase(std::remove(map_stage_jobs_.begin(), map_stage_jobs_.end(), job), map_stage_jobs_.end());
}
int32_t ShuffleMapStage::num_available_outputs() const {
    if (!tracker_ || !shuffle_dep) throw std::logic_error("ShuffleMapStage needs real tracker and dependency");
    return tracker_->get_num_available_outputs(shuffle_dep->shuffle_id());
}
std::vector<int32_t> ShuffleMapStage::find_missing_partitions() const {
    if (!tracker_ || !shuffle_dep) throw std::logic_error("ShuffleMapStage needs real tracker and dependency");
    auto missing = tracker_->find_missing_partitions(shuffle_dep->shuffle_id());
    if (missing) return *missing;
    std::vector<int32_t> all(num_partitions);std::iota(all.begin(), all.end(), 0);return all;
}
ActiveJob::ActiveJob(int32_t id, Stage::Ptr stage, util::CallSite site, std::shared_ptr<JobListener> listener,
    std::shared_ptr<JobArtifactSet> artifacts, std::shared_ptr<LocalProperties> properties)
    : job_id(id), final_stage(std::move(stage)), call_site(std::move(site)), listener(std::move(listener)),
      artifacts(std::move(artifacts)), properties(std::move(properties)), num_partitions(job_partitions(final_stage)),
      finished(num_partitions, false) {}
}
