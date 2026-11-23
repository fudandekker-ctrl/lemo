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
#pragma once
#include "cspark/rdd/rdd_base.hpp"
#include "cspark/rdd/iterator.hpp"
#include "cspark/rdd/checkpoint.hpp"
#include "cspark/rdd/storage_level.hpp"
#include "cspark/rdd/shuffle_services.hpp"
#include <stdexcept>
#include <atomic>
namespace cspark::rdd {
template<class T> class OneToOneDependency;
template<class T> class RDD : public RDDNode {
public:
    using IteratorPtr = std::shared_ptr<cspark::Iterator<T>>;
    RDD &with_resources(std::shared_ptr<resource::ResourceProfile> profile) {
        RDDNode::with_resources(std::move(profile));
        return *this;
    }
    // The iterator/context lifecycle is implemented; native compute, cache and
    // full Task backend remain separate. No value loop or codec lives here.
    virtual IteratorPtr compute(const Partition &, TaskContext &) const = 0;
    // RDD.scala:334-339: this final entry preserves the cache-vs-compute
    // decision. Registration marks intent; native BlockManager is still not
    // connected. A marked RDD must not silently bypass get_or_compute.
    virtual IteratorPtr iterator(const Partition &split,TaskContext &context) const final {
        if (!get_storage_level()->equals(*storage::StorageLevel::none()))
            return get_or_compute(split,context);
        return compute_or_read_checkpoint(split,context);
    }
    storage::StorageLevel::Ptr get_storage_level() const override { return std::atomic_load(&storage_level_); }
    virtual RDD &persist(storage::StorageLevel::Ptr level) {
        // LocalRDDCheckpointData/localCheckpoint do not exist in this backend
        // yet. Its transformStorageLevel/allowOverride branch belongs to that
        // source module; all currently supported checkpoint kinds are nonlocal.
        return persist_level(std::move(level),false);
    }
    virtual RDD &persist() { return persist(storage::StorageLevel::memory_only()); }
    virtual RDD &cache() { return persist(); }
    virtual RDD &unpersist(bool blocking=false) {
        // Source clears the level only after the context's remove/deregister
        // operation returns. A failure cannot falsely publish NONE.
        context()->unpersist_rdd(id(),blocking);
        std::atomic_store(&storage_level_,storage::StorageLevel::none());
        return *this;
    }
    virtual IteratorPtr compute_or_read_checkpoint(const Partition &split,TaskContext &context) const {
        if (is_checkpointed_and_materialized()) return first_parent<T>()->iterator(split,context);
        return compute(split,context);
    }
    template<class U> std::shared_ptr<RDD<U>> parent(size_t index) const {
        auto result = std::dynamic_pointer_cast<RDD<U>>(dependencies()->at(index)->rdd_node());
        if (!result) throw std::invalid_argument("RDD parent element type mismatch");
        return result;
    }
    template<class U> std::shared_ptr<RDD<U>> first_parent() const { return parent<U>(0); }
protected:
    virtual IteratorPtr get_or_compute(const Partition &,TaskContext &) const {
        throw std::logic_error("RDD cached execution requires native BlockManager and TaskMetrics integration");
    }
    RDD(std::shared_ptr<SparkContext> context, Dependencies dependencies)
        : RDDNode(std::move(context), std::move(dependencies)) {}
    template<class U> explicit RDD(const std::shared_ptr<RDD<U>> &parent);
    void set_checkpoint_data(std::shared_ptr<RDDCheckpointData<T>> data) const { install_checkpoint_data(std::move(data)); }
private:
    RDD &persist_level(storage::StorageLevel::Ptr level,bool allow_override) {
        if (!level) throw std::invalid_argument("RDD persistence requires a StorageLevel");
        if (!get_storage_level()->equals(*storage::StorageLevel::none()) &&
            !level->equals(*get_storage_level()) && !allow_override)
            throw std::logic_error("Cannot change storage level of an RDD after it was already assigned a level");
        if (get_storage_level()->equals(*storage::StorageLevel::none())) {
            auto self=this->shared_from_this();
            auto cleaner=context()->cleaner();
            if (cleaner) cleaner->register_rdd_for_cleanup(self);
            context()->persist_rdd(self);
        }
        std::atomic_store(&storage_level_,std::move(level));
        return *this;
    }
    // Spark's volatile metadata reference, not a C++ cache or value store.
    mutable storage::StorageLevel::Ptr storage_level_ = storage::StorageLevel::none();
    std::shared_ptr<DependencyNode> checkpoint_dependency(Ptr) const override;
};
class CheckpointRDDPartition : public Partition {
public:
    explicit CheckpointRDDPartition(int32_t index) : index_(index) {}
    int32_t index() const override { return index_; }
private: const int32_t index_;
};
template<class T> class CheckpointRDD : public RDD<T> {
protected:
    explicit CheckpointRDD(std::shared_ptr<SparkContext> context) : RDD<T>(std::move(context), {}) {}
    // Checkpoint storage, actions and localCheckpoint public APIs are not yet
    // implemented. A checkpoint RDD may not install further checkpoint data.
    void set_checkpoint_data(std::shared_ptr<RDDCheckpointData<T>>) const = delete;
};
} // namespace cspark::rdd
#include "cspark/rdd/dependency.hpp"
namespace cspark::rdd {
template<class T> std::shared_ptr<DependencyNode> RDD<T>::checkpoint_dependency(Ptr checkpoint) const {
    auto typed = std::dynamic_pointer_cast<RDD<T>>(checkpoint);
    if (!typed) throw std::logic_error("checkpoint RDD element type mismatch");
    return std::make_shared<OneToOneDependency<T>>(std::move(typed));
}
template<class T> template<class U> RDD<T>::RDD(const std::shared_ptr<RDD<U>> &parent)
    : RDDNode(parent ? parent->context() : throw std::invalid_argument("null RDD parent"),
        {std::make_shared<OneToOneDependency<U>>(parent)}) {}
} // namespace cspark::rdd
