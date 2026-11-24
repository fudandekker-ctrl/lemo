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
// Source: core/src/main/scala/org/apache/spark/scheduler/Stage.scala.
#pragma once
#include "cspark/scheduler/stage_info.hpp"
#include "cspark/rdd/rdd_base.hpp"
#include "cspark/scheduler/native_stage_input.hpp"
#include <variant>
#include <unordered_set>
namespace cspark::rdd { class ShuffleDependencyNode; }
namespace cspark::scheduler {
class Stage {
private:
    using Input = std::variant<std::shared_ptr<rdd::RDDNode>, std::shared_ptr<const NativeStageInput>>;
    const Input input_;
public:
    using Ptr = std::shared_ptr<Stage>;
    virtual ~Stage() = default;
    const int32_t id;
    const std::shared_ptr<rdd::RDDNode> &rdd() const;
    const NativeStageInput *native_input() const;
    const std::optional<uint64_t> &native_round() const { return native_round_; }
    // Observe the sole master's round; never allocate a competing attempt.
    void observe_native_attempt(uint64_t master_round, int32_t num_partitions_to_compute,
        StageInfo::LocalityPreferences preferences = {});
    const int32_t num_tasks;
    const std::vector<Ptr> parents;
    const int32_t first_job_id;
    const util::CallSite call_site;
    const int32_t resource_profile_id;
    const int32_t num_partitions;
    std::unordered_set<int32_t> job_ids;
    const std::string name, details;
    std::unordered_set<int32_t> failed_attempt_ids;
    int32_t get_next_attempt_id() const;
    void clear_failures() { failed_attempt_ids.clear(); }
    void make_new_stage_attempt(int32_t num_partitions_to_compute, StageInfo::LocalityPreferences preferences = {});
    void increase_attempt_id_on_first_skip();
    const StageInfo::Ptr &latest_info() const { return latest_info_; }
    int32_t hash_code() const { return id; }
    bool operator==(const Stage &other) const { return id == other.id; }
    bool operator!=(const Stage &other) const { return !(*this == other); }
    virtual std::vector<int32_t> find_missing_partitions() const = 0;
    bool is_indeterminate() const;
protected:
    // The final argument is a native construction-only projection: Scala sets
    // subclass parameter fields before super, unlike C++ object construction.
    Stage(int32_t id, std::shared_ptr<rdd::RDDNode>, int32_t num_tasks,
        std::vector<Ptr> parents, int32_t first_job_id, util::CallSite, int32_t resource_profile_id,
        std::shared_ptr<const rdd::ShuffleDependencyNode> constructing_shuffle_dependency = {});
    Stage(int32_t id, std::shared_ptr<const NativeStageInput>, int32_t num_tasks,
        std::vector<Ptr> parents, int32_t first_job_id,
        std::optional<int32_t> constructing_native_shuffle_id = {});
private:
    int32_t next_attempt_id_ = 0;
    std::optional<uint64_t> native_round_;
    StageInfo::Ptr latest_info_;
};
struct StageHash { size_t operator()(const Stage::Ptr &stage) const { return stage ? std::hash<int32_t>{}(stage->id) : size_t(0); } };
struct StageEqual { bool operator()(const Stage::Ptr &a, const Stage::Ptr &b) const { return a && b ? a->id == b->id : a == b; } };
using StageSet = std::unordered_set<Stage::Ptr, StageHash, StageEqual>;
}
