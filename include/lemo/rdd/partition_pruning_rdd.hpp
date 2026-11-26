/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// core/.../rdd/PartitionPruningRDD.scala. The filter is construction-only.
#pragma once
#include "lemo/rdd/rdd.hpp"
#include "lemo/rdd/dependency.hpp"
#include <functional>
#include <stdexcept>

namespace lemo::rdd {
class PartitionPruningRDDPartition final : public Partition {
public:
    PartitionPruningRDDPartition(int32_t index, std::shared_ptr<const Partition> parent)
        : index_(index), parent_(std::move(parent)) {}
    int32_t index() const override { return index_; }
    const std::shared_ptr<const Partition> &parent_split() const { return parent_; }
private:
    int32_t index_;
    std::shared_ptr<const Partition> parent_;
};
template<class T> class PruneDependency final : public NarrowDependency<T> {
public:
    using Filter = std::function<bool(int32_t)>;
    PruneDependency(std::shared_ptr<RDD<T>> parent, const Filter &filter) : NarrowDependency<T>(parent) {
        if(!parent || !filter)throw std::invalid_argument("Partition pruning requires its actual parent and filter");
        for(const auto &partition:*parent->partitions())if(filter(partition->index()))
            partitions_.push_back(std::make_shared<PartitionPruningRDDPartition>(int32_t(partitions_.size()),partition));
    }
    std::vector<int32_t> get_parents(int32_t index) const override {
        return {std::static_pointer_cast<const PartitionPruningRDDPartition>(partitions_.at(size_t(index)))->parent_split()->index()};
    }
    const typename RDD<T>::Partitions &selected_partitions() const { return partitions_; }
private:
    typename RDD<T>::Partitions partitions_;
};
template<class T> class PartitionPruningRDD final : public RDD<T> {
public:
    PartitionPruningRDD(std::shared_ptr<RDD<T>> parent, typename PruneDependency<T>::Filter filter)
        : PartitionPruningRDD(std::make_shared<PruneDependency<T>>(std::move(parent),filter)) {}
    typename RDD<T>::IteratorPtr compute(const Partition &split, TaskContext &context) const override {
        const auto dependency = prune_dependency();
        const auto *selected=dynamic_cast<const PartitionPruningRDDPartition *>(&split);
        if(!selected || split.index()<0 || size_t(split.index())>=dependency->selected_partitions().size() ||
                dependency->selected_partitions()[size_t(split.index())].get()!=&split)
            throw std::invalid_argument("foreign PartitionPruningRDD partition");
        // Keep the same dependency snapshot through parent selection. A
        // concurrent lineage replacement cannot mix this split with a new RDD.
        auto iterator = dependency->rdd()->iterator(*selected->parent_split(),context);
        if (!iterator) throw std::logic_error("Partition pruning parent returned no iterator");
        struct InputLease {
            // Close the actual iterator before releasing its old input graph.
            const std::shared_ptr<const PruneDependency<T>> dependency;
            const typename RDD<T>::IteratorPtr iterator;
        };
        auto lease = std::make_shared<InputLease>(InputLease{dependency,iterator});
        // Preserve the real iterator object/type and its interruption behavior;
        // only the native borrow lifetime acquires this dependency snapshot.
        return typename RDD<T>::IteratorPtr(lease,iterator.get());
    }
    std::string formatted_class_name() const override { return "PartitionPruningRDD"; }
protected:
    typename RDD<T>::Partitions get_partitions() const override { return prune_dependency()->selected_partitions(); }
private:
    explicit PartitionPruningRDD(std::shared_ptr<PruneDependency<T>> dependency)
        : RDD<T>(dependency->rdd()->context(),{dependency}) {}
    std::shared_ptr<const PruneDependency<T>> prune_dependency() const {
        const auto snapshot = this->dependencies();
        const auto dependency = snapshot && snapshot->size() == 1 ?
            std::dynamic_pointer_cast<const PruneDependency<T>>(snapshot->front()) : nullptr;
        if (!dependency) throw std::logic_error("Partition pruning requires its active PruneDependency");
        return dependency;
    }
};
} // namespace lemo::rdd
