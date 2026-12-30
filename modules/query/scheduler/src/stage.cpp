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
#include "lemo/scheduler/result_stage.hpp"
#include "lemo/scheduler/shuffle_map_stage.hpp"
#include "lemo/scheduler/active_job.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include <algorithm>
#include <limits>
#include <numeric>
#include <unordered_set>
#include "lemo/rdd/accumulator.hpp"
namespace lemo::scheduler {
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
NativeStageProvenance freeze_provenance(NativeStageProvenance value) {
    if (value.profile_id < 0 || !value.make_registered_metrics)
        throw std::invalid_argument("Native Stage requires actual provenance and metrics registration");
    if (std::holds_alternative<FragmentOrigin>(value.origin)) {
        if (value.determinism != rdd::DeterministicLevel::DETERMINATE)
            throw std::invalid_argument("Native fragment requires deterministic input");
        return value;
    }
    auto &source = std::get<RddOrigin>(value.origin);
    if (source.rdd_id < 0 || source.rdd_infos.empty())
        throw std::invalid_argument("Native Stage requires RDD provenance");
    for (auto &info : source.rdd_infos) {
        if (!info || !info->storage_level || info->num_partitions < 0)
            throw std::invalid_argument("Native Stage has invalid RDD provenance");
        info = std::make_shared<const storage::RDDInfo>(*info);
    }
    if (source.rdd_infos.front()->id != source.rdd_id ||
        source.rdd_infos.front()->output_deterministic_level != value.determinism)
        throw std::invalid_argument("Native Stage root provenance mismatch");
    return value;
}
int32_t checked_partition_count(const std::shared_ptr<const NativeStageDomain> &domain) {
    if (!domain) throw std::invalid_argument("Native Stage has null domain");
    domain->validate_binding();
    const auto &parts = domain->partitions();
    const auto size = count(parts.size());
    std::unordered_set<uint32_t> ids;
    ids.reserve(parts.size());
    for (const auto &part : parts) if (!ids.insert(part.task_id).second)
        throw std::invalid_argument("Native Stage has duplicate Task identity");
    return size;
}
const NativeStageInput &native(const std::shared_ptr<const NativeStageInput> &input) {
    if (!input) throw std::invalid_argument("Native Stage has null input");
    return *input;
}
void validate_indices(const std::vector<int32_t> &indices, int32_t size) {
    // Strictly increasing indices need no auxiliary set. Arbitrary orders
    // are also legal, provided every index is unique and in range.
    if (indices.empty()) return;
    if (indices.front() >= 0 && indices.back() < size &&
        std::adjacent_find(indices.begin(), indices.end(), [](int32_t a, int32_t b) { return a >= b; }) == indices.end())
        return;
    std::unordered_set<int32_t> seen;
    for (auto index : indices) if (index < 0 || index >= size || !seen.insert(index).second)
        throw std::invalid_argument("Native Stage execution partition outside unique dense domain");
}
}
NativeStageInput::NativeStageInput(NativeStageProvenance provenance, std::shared_ptr<const NativeStageDomain> domain)
    : provenance_(freeze_provenance(std::move(provenance))), domain_(std::move(domain)),
      partition_count_(checked_partition_count(domain_)) {}
int32_t NativeStageInput::num_partitions() const {
    domain_->validate_binding();
    return partition_count_;
}
std::shared_ptr<executor::TaskMetrics> NativeStageInput::make_registered_metrics() const {
    auto metrics = provenance_.make_registered_metrics();
    if (!metrics) throw std::logic_error("Native Stage metrics factory returned null");
    for (const auto &entry : metrics->name_to_accums()) if (!entry.second || !entry.second->is_registered() || util::AccumulatorContext::get(entry.second->id()) != entry.second)
        throw std::logic_error("Native Stage requires registered metrics");
    return metrics;
}
Stage::Stage(int32_t id, std::shared_ptr<rdd::RDDNode> rdd, int32_t num_tasks,
    std::vector<Ptr> parents, int32_t first_job_id, util::CallSite site, int32_t profile,
    std::shared_ptr<const rdd::ShuffleDependencyNode> constructing_shuffle_dependency)
    : input_(std::move(rdd)), id(id), num_tasks(num_tasks), parents(std::move(parents)), first_job_id(first_job_id),
      call_site(std::move(site)), resource_profile_id(profile), num_partitions(partitions(this->rdd())),
      name(call_site.short_form), details(call_site.long_form) {
    latest_info_ = StageInfo::from_stage_impl(*this, next_attempt_id_, {}, {}, {}, profile, constructing_shuffle_dependency);
}
Stage::Stage(int32_t id, std::shared_ptr<const NativeStageInput> input, int32_t tasks,
    std::vector<Ptr> parents, int32_t first_job_id, std::optional<int32_t> shuffle_id)
    : input_(input), id(id), num_tasks(tasks), parents(std::move(parents)), first_job_id(first_job_id),
      call_site(native(input).provenance().call_site), resource_profile_id(native(input).provenance().profile_id),
      num_partitions(native(input).num_partitions()), name(call_site.short_form), details(call_site.long_form) {
    if (const auto *fragment = std::get_if<FragmentOrigin>(&input->provenance().origin)) {
        if (num_tasks != num_partitions)
            throw std::invalid_argument("Native fragment requires the full task domain");
        if (fragment->shuffle_id != shuffle_id || (fragment->broadcast && (shuffle_id || !this->parents.empty())))
            throw std::invalid_argument("Native fragment Shuffle identity mismatch or non-root broadcast");
        if (this->parents.size() > 2) throw std::invalid_argument("Too many native fragment parents");
        std::unordered_set<int32_t> stages{id}, shuffles;
        if (shuffle_id) shuffles.insert(*shuffle_id);
        std::unordered_set<uint32_t> executions{fragment->execution_stage};
        for (const auto &parent : this->parents) {
            const auto *origin = parent && parent->native_input() ?
                std::get_if<FragmentOrigin>(&parent->native_input()->provenance().origin) : nullptr;
            if (!origin || !stages.insert(parent->id).second || !executions.insert(origin->execution_stage).second)
                throw std::invalid_argument("Native fragment needs distinct fragment parents");
            if (const auto map = std::dynamic_pointer_cast<ShuffleMapStage>(parent)) {
                // An intermediate Hash writer consumes both scan maps or
                // one broadcast collection. Only the Result reads it alone.
                if ((shuffle_id && this->parents.size() != 2) ||
                    ((shuffle_id || this->parents.size() == 2) && !map->parents.empty()))
                    throw std::invalid_argument("Native fragment changed the Join writer parents");
                if (origin->broadcast || origin->shuffle_id != map->shuffle_id() ||
                    !shuffles.insert(map->shuffle_id()).second)
                    throw std::invalid_argument("Native fragment requires distinct Shuffle writers");
            } else if (this->parents.size() != 1 || !origin->broadcast ||
                       !std::dynamic_pointer_cast<ResultStage>(parent)) {
                throw std::invalid_argument("Native fragment requires a single broadcast collection parent");
            }
        }
    }
    latest_info_ = StageInfo::from_stage_impl(*this, 0, {}, {}, {}, resource_profile_id, {}, shuffle_id);
}
const std::shared_ptr<rdd::RDDNode> &Stage::rdd() const {
    if (native_input()) throw std::logic_error("Native Stage has no runtime RDD");
    return std::get<std::shared_ptr<rdd::RDDNode>>(input_);
}
const NativeStageInput *Stage::native_input() const {
    const auto *value = std::get_if<std::shared_ptr<const NativeStageInput>>(&input_);
    return value ? value->get() : nullptr;
}
int32_t Stage::get_next_attempt_id() const {
    if (native_input()) throw std::logic_error("Native Stage observes master attempts");
    return next_attempt_id_;
}
void Stage::observe_native_attempt(uint64_t round, int32_t compute, StageInfo::LocalityPreferences preferences) {
    const auto *input = native_input();
    if (!input) throw std::logic_error("RDD Stage cannot observe native attempts");
    // Reject a stale domain before creating any new accumulator registrations.
    input->domain()->validate_binding();
    if (!round || (native_round_ && round <= *native_round_)) throw std::invalid_argument("Native Stage round must advance");
    if (compute < 0 || compute > num_tasks) throw std::invalid_argument("Native Stage compute count outside task domain");
    auto metrics = input->make_registered_metrics();
    if (latest_info_->task_metrics == metrics) throw std::logic_error("Native Stage requires fresh metrics");
    // Preserve source Int attempt display without narrowing the master's round identity.
    const auto display = uint32_t(round - 1);
    const auto attempt = display <= uint32_t(std::numeric_limits<int32_t>::max()) ? int32_t(display) : int32_t(int64_t(display) - (int64_t(1) << 32));
    auto info = StageInfo::from_stage(*this, attempt, compute, std::move(metrics), std::move(preferences), resource_profile_id);
    latest_info_ = std::move(info);
    native_round_ = round;
}
void Stage::make_new_stage_attempt(int32_t compute, StageInfo::LocalityPreferences preferences) {
    if (native_input()) throw std::logic_error("Native Stage observes master attempts");
    auto metrics = std::make_shared<executor::TaskMetrics>();
    metrics->register_with_context(*rdd()->context());
    latest_info_ = StageInfo::from_stage(*this, next_attempt_id_, compute, std::move(metrics), std::move(preferences), resource_profile_id);
    const auto next = uint32_t(next_attempt_id_) + uint32_t(1);
    next_attempt_id_ = next <= uint32_t(std::numeric_limits<int32_t>::max()) ? int32_t(next) : int32_t(int64_t(next) - (int64_t(1) << 32));
}
void Stage::increase_attempt_id_on_first_skip() { if (native_input()) throw std::logic_error("Native Stage observes master attempts"); if (next_attempt_id_ == 0) next_attempt_id_ = 1; }
bool Stage::is_indeterminate() const { return (native_input() ? native_input()->provenance().determinism : rdd()->output_deterministic_level()) == rdd::DeterministicLevel::INDETERMINATE; }
ResultStage::ResultStage(int32_t id, std::shared_ptr<rdd::RDDNode> rdd, Function func, std::vector<int32_t> parts,
    std::vector<Ptr> parents, int32_t first_job_id, util::CallSite site, int32_t profile)
    : Stage(id, std::move(rdd), count(parts.size()), std::move(parents), first_job_id, std::move(site), profile),
      partitions(std::move(parts)), func_(std::move(func)) {}
ResultStage::ResultStage(int32_t id, std::shared_ptr<const NativeStageInput> input, std::vector<int32_t> parts,
    std::vector<Ptr> parents, int32_t first_job_id)
    : Stage(id, std::move(input), count(parts.size()), std::move(parents), first_job_id), partitions(std::move(parts)) {
    validate_indices(partitions, num_partitions);
}
const ResultStage::Function &ResultStage::func() const {
    if (native_input()) throw std::logic_error("Native ResultStage has no RDD function");
    return func_;
}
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
      outputs_(RDDOutputs{std::move(dependency), std::move(tracker)}) {}
ShuffleMapStage::ShuffleMapStage(int32_t id, std::shared_ptr<const NativeStageInput> input,
    std::vector<Ptr> parents, int32_t first_job_id, int32_t shuffle_id,
    std::shared_ptr<const NativeStageOutputAvailability> availability)
    : Stage(id, input, native(input).partition_count_, std::move(parents), first_job_id, shuffle_id),
      outputs_(NativeOutputs{shuffle_id, std::move(availability)}) {
    if (shuffle_id < 0 || !std::get<NativeOutputs>(outputs_).availability)
        throw std::invalid_argument("Native ShuffleMapStage requires source shuffle and output view");
}
const std::shared_ptr<const rdd::ShuffleDependencyNode> &ShuffleMapStage::shuffle_dep() const {
    if (native_input()) throw std::logic_error("Native ShuffleMapStage has no runtime dependency");
    return std::get<RDDOutputs>(outputs_).dependency;
}
int32_t ShuffleMapStage::shuffle_id() const {
    if (auto output = std::get_if<NativeOutputs>(&outputs_)) return output->shuffle_id;
    const auto &dep = shuffle_dep();
    if (!dep) throw std::logic_error("ShuffleMapStage needs real dependency");
    return dep->shuffle_id();
}
void ShuffleMapStage::add_active_job(std::shared_ptr<ActiveJob> job) { map_stage_jobs_.insert(map_stage_jobs_.begin(), std::move(job)); }
void ShuffleMapStage::remove_active_job(const std::shared_ptr<ActiveJob> &job) {
    map_stage_jobs_.erase(std::remove(map_stage_jobs_.begin(), map_stage_jobs_.end(), job), map_stage_jobs_.end());
}
int32_t ShuffleMapStage::num_available_outputs() const {
    if (auto output = std::get_if<NativeOutputs>(&outputs_)) {
        output->availability->require_active();
        const auto result = output->availability->num_available_outputs();
        if (result < 0 || result > num_partitions) throw std::logic_error("Native output availability outside domain");
        return result;
    }
    const auto &output = std::get<RDDOutputs>(outputs_);
    if (!output.tracker || !output.dependency) throw std::logic_error("ShuffleMapStage needs real tracker and dependency");
    return output.tracker->get_num_available_outputs(output.dependency->shuffle_id());
}
std::vector<int32_t> ShuffleMapStage::find_missing_partitions() const {
    std::optional<std::vector<int32_t>> missing;
    if (auto output = std::get_if<NativeOutputs>(&outputs_)) {
        output->availability->require_active();
        missing = output->availability->find_missing_partitions();
        if (missing) validate_indices(*missing, num_partitions);
    } else {
        const auto &rdd_output = std::get<RDDOutputs>(outputs_);
        if (!rdd_output.tracker || !rdd_output.dependency) throw std::logic_error("ShuffleMapStage needs real tracker and dependency");
        missing = rdd_output.tracker->find_missing_partitions(rdd_output.dependency->shuffle_id());
    }
    if (missing) return std::move(*missing);
    std::vector<int32_t> all(num_partitions);std::iota(all.begin(), all.end(), 0);return all;
}
ActiveJob::ActiveJob(int32_t id, Stage::Ptr stage, util::CallSite site, std::shared_ptr<JobListener> listener,
    std::shared_ptr<JobArtifactSet> artifacts, std::shared_ptr<LocalProperties> properties)
    : job_id(id), final_stage(std::move(stage)), call_site(std::move(site)), listener(std::move(listener)),
      artifacts(std::move(artifacts)), properties(std::move(properties)), num_partitions(job_partitions(final_stage)),
      finished(num_partitions, false) {}
}
