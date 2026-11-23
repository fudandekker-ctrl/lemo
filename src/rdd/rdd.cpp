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
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/rdd/rdd_base.hpp"
#include "cspark/rdd/checkpoint.hpp"
#include "cspark/rdd/shuffle_dependency.hpp"
#include "cspark/rdd/resource_profile_manager.hpp"
#include <atomic>
#include <algorithm>
#include <functional>
#include <limits>
#include <stdexcept>
#include <unordered_set>
namespace cspark::rdd {
namespace {
int32_t allocate_id(const std::shared_ptr<SparkContext> &context) {
    if (!context) throw std::invalid_argument("RDD lacks SparkContext");
    return context->new_rdd_id();
}
RDDNode::Scope capture_scope(const SparkContext &context) {
    const auto json = context.get_local_property(SparkContext::RDD_SCOPE_KEY);
    if (!json) return std::nullopt;
    return RDDOperationScope::from_json(*json); // Unsupported mapping must fail construction.
}
std::recursive_mutex checkpoint_lock;
}
RDDNode::RDDNode(std::shared_ptr<SparkContext> context, Dependencies deps)
    : context_(std::move(context)), id_(allocate_id(context_)), constructor_dependencies_(std::make_shared<const Dependencies>(std::move(deps))),
      creation_site_(context_->get_call_site()), scope_(capture_scope(*context_)) {}
std::optional<std::string> RDDNode::name() const { std::lock_guard<std::recursive_mutex> lock(state_lock_); return name_; }
RDDNode &RDDNode::set_name(std::optional<std::string> value) { std::lock_guard<std::recursive_mutex> lock(state_lock_); name_ = std::move(value); return *this; }
RDDNode &RDDNode::with_resources(std::shared_ptr<resource::ResourceProfile> profile) {
    {
        std::lock_guard<std::recursive_mutex> lock(state_lock_);
        resource_profile_ = std::move(profile);
    }
    // RDD.scala:1853-1856 publishes the original reference before looking up
    // the manager or calling add. A registration error does not roll it back.
    auto manager = context_->resource_profile_manager();
    if (!manager) throw std::logic_error("SparkContext resource profile manager is not connected");
    std::shared_ptr<resource::ResourceProfile> current;
    {
        std::lock_guard<std::recursive_mutex> lock(state_lock_);
        current = resource_profile_;
    }
    if (!current) throw std::invalid_argument("RDD.with_resources has no ResourceProfile");
    manager->add_resource_profile(current);
    return *this;
}
std::shared_ptr<resource::ResourceProfile> RDDNode::get_resource_profile() const {
    std::lock_guard<std::recursive_mutex> lock(state_lock_);
    return resource_profile_;
}
bool RDDNode::is_barrier() const {
    std::lock_guard<std::recursive_mutex> lock(properties_lock_);
    if (!barrier_) barrier_=get_is_barrier();
    return *barrier_;
}
bool RDDNode::get_is_barrier() const {
    const auto deps=dependencies();
    for (const auto &dep:*deps) {
        if (!dep) throw std::invalid_argument("RDD barrier metadata has a null dependency");
        if (dynamic_cast<const ShuffleDependencyNode *>(dep.get())) continue;
        auto parent=dep->rdd_node();
        if (!parent) throw std::invalid_argument("RDD barrier metadata has no parent");
        if (parent->is_barrier()) return true;
    }
    return false;
}
DeterministicLevel RDDNode::output_deterministic_level() const {
    // ReliableRDDCheckpointData's materialized promotion is not yet installed.
    // Existing generic/native checkpoint data is not that source subtype; do
    // not classify every materialized checkpoint as a reliable one.
    std::lock_guard<std::recursive_mutex> lock(properties_lock_);
    if (!output_deterministic_level_) output_deterministic_level_=get_output_deterministic_level();
    return *output_deterministic_level_;
}
DeterministicLevel RDDNode::get_output_deterministic_level() const {
    auto result=DeterministicLevel::DETERMINATE;
    const auto deps=dependencies();
    for (const auto &dep:*deps) {
        if (!dep) throw std::invalid_argument("RDD determinism metadata has a null dependency");
        auto parent=dep->rdd_node();
        if (!parent) throw std::invalid_argument("RDD determinism metadata has no parent");
        DeterministicLevel candidate;
        if (const auto *shuffle=dynamic_cast<const ShuffleDependencyNode *>(dep.get())) {
            auto existing=parent->partitioner();
            bool same=false;
            if (existing) {
                auto target=shuffle->partitioner();
                if (!target) throw std::invalid_argument("RDD shuffle determinism has no partitioner");
                same=existing->equals(*target);
            }
            const auto upstream=parent->output_deterministic_level();
            if (same || upstream==DeterministicLevel::INDETERMINATE) candidate=upstream;
            else candidate=shuffle->has_key_ordering() && shuffle->has_aggregator()?
                DeterministicLevel::DETERMINATE:DeterministicLevel::UNORDERED;
        } else candidate=parent->output_deterministic_level();
        if (int(candidate)>int(result)) result=candidate;
    }
    return result;
}
RDDNode::DependencySnapshot RDDNode::get_dependencies() const { return constructor_dependencies_; }
std::shared_ptr<CheckpointDataState> RDDNode::checkpoint_data() const { return std::atomic_load(&checkpoint_data_); }
void RDDNode::install_checkpoint_data(std::shared_ptr<CheckpointDataState> data) const { std::atomic_store(&checkpoint_data_, std::move(data)); }
RDDNode::Ptr RDDNode::checkpoint_rdd() const { auto data = checkpoint_data(); return data ? data->checkpoint_rdd() : Ptr{}; }
bool RDDNode::is_checkpointed_and_materialized() const { auto data = checkpoint_data(); return data && data->is_checkpointed(); }
RDDNode::DependencySnapshot RDDNode::dependencies() const {
    if (auto checkpoint = checkpoint_rdd()) {
        return std::make_shared<const Dependencies>(Dependencies{checkpoint_dependency(std::move(checkpoint))});
    }
    auto result = std::atomic_load(&dependencies_);
    if (!result) {
        std::lock_guard<std::recursive_mutex> lock(state_lock_);
        result = std::atomic_load(&dependencies_);
        if (!result) { result = get_dependencies(); std::atomic_store(&dependencies_, result); }
    }
    return result;
}
RDDNode::DependencySnapshot RDDNode::internal_dependencies() const {
    std::lock_guard<std::recursive_mutex> lock(state_lock_);
    if (has_legacy_dependencies_) return legacy_dependencies_.lock();
    auto result = std::atomic_load(&dependencies_);
    if (!result) { result = get_dependencies(); std::atomic_store(&dependencies_, result); }
    return result;
}
RDDNode::PartitionSnapshot RDDNode::partitions() const {
    if (auto checkpoint = checkpoint_rdd()) return checkpoint->partitions();
    auto result = std::atomic_load(&partitions_);
    if (!result) {
        std::lock_guard<std::recursive_mutex> lock(state_lock_);
        result = std::atomic_load(&partitions_);
        if (!result) {
            result = std::make_shared<const Partitions>(get_partitions());
            // Preserve source assignment-before-index-check failure behavior.
            std::atomic_store(&partitions_, result);
            for (size_t index = 0; index < result->size(); ++index)
                if (!(*result)[index] || int64_t((*result)[index]->index()) != static_cast<int64_t>(index))
                    throw std::invalid_argument("RDD partition index differs from position");
        }
    }
    return result;
}
int32_t RDDNode::get_num_partitions() const {
    const auto count = partitions()->size();
    if (count > size_t(std::numeric_limits<int32_t>::max())) throw std::overflow_error("RDD partition array exceeds source Int domain");
    return static_cast<int32_t>(count);
}
std::vector<std::string> RDDNode::preferred_locations(const Partition &partition) const {
    if (auto checkpoint = checkpoint_rdd()) return checkpoint->get_preferred_locations(partition);
    return get_preferred_locations(partition);
}
std::vector<RDDNode::Ptr> RDDNode::get_narrow_ancestors() const {
    std::unordered_set<const RDDNode *> visited;
    std::vector<Ptr> result;
    std::function<void(const RDDNode &)> visit = [&](const RDDNode &rdd) {
        const auto dependencies = rdd.dependencies();
        for (const auto &dependency : *dependencies) {
            if (!dynamic_cast<const NarrowDependencyNode *>(dependency.get())) continue;
            auto parent = dependency->rdd_node();
            if (!parent) throw std::invalid_argument("null narrow RDD parent");
            if (visited.insert(parent.get()).second) { result.push_back(parent); visit(*parent); }
        }
    };
    visit(*this);
    result.erase(std::remove_if(result.begin(), result.end(), [&](const auto &parent) { return parent.get() == this; }), result.end());
    return result;
}
void RDDNode::clear_dependencies() const { std::lock_guard<std::recursive_mutex> lock(state_lock_); std::atomic_store(&dependencies_, DependencySnapshot{}); }
void RDDNode::mark_checkpointed() const {
    std::lock_guard<std::recursive_mutex> lock(state_lock_);
    legacy_dependencies_ = std::atomic_load(&dependencies_); has_legacy_dependencies_ = true;
    clear_dependencies();
    std::atomic_store(&partitions_, PartitionSnapshot{});
    constructor_dependencies_.reset();
}
CheckpointDataState::CheckpointDataState(const std::shared_ptr<RDDNode> &rdd) : original_(rdd) {
    if (!rdd) throw std::invalid_argument("null checkpoint RDD owner");
}
void CheckpointDataState::checkpoint() {
    RDDNode::Ptr original;
    {
        std::lock_guard<std::recursive_mutex> lock(checkpoint_lock);
        if (state_ != CheckpointState::Initialized) return;
        original = original_.lock();
        if (!original) throw std::logic_error("checkpoint RDD owner expired");
        state_ = CheckpointState::CheckpointingInProgress;
    }
    auto result = do_checkpoint_node();
    if (!result) throw std::logic_error("checkpoint provider returned null RDD");
    {
        std::lock_guard<std::recursive_mutex> lock(checkpoint_lock);
        checkpoint_rdd_ = std::move(result);
        state_ = CheckpointState::Checkpointed;
        original->mark_checkpointed();
    }
}
bool CheckpointDataState::is_checkpointed() const { std::lock_guard<std::recursive_mutex> lock(checkpoint_lock); return state_ == CheckpointState::Checkpointed; }
RDDNode::Ptr CheckpointDataState::checkpoint_rdd() const { std::lock_guard<std::recursive_mutex> lock(checkpoint_lock); return checkpoint_rdd_; }
RDDNode::PartitionSnapshot CheckpointDataState::get_partitions() const {
    std::lock_guard<std::recursive_mutex> lock(checkpoint_lock);
    return checkpoint_rdd_ ? checkpoint_rdd_->partitions() : std::make_shared<const RDDNode::Partitions>();
}
} // namespace cspark::rdd
